"""Redis-backed session and cart state store with idempotent deterministic replay."""

from __future__ import annotations

import json
import time
from collections import defaultdict
from typing import Any, Iterable

import redis

from src.config import AppConfig
from src.models import EcommerceEvent, ImportReport, LoadStats, SessionState
from src.reconstructor import reconstruct_session


class RedisSessionStore:
    """Manages session, cart, view, purchase, and analytics state in Redis."""

    def __init__(self, config: AppConfig, client: redis.Redis | None = None) -> None:
        self.config = config
        self.client = client or redis.Redis(
            host=config.redis_host,
            port=config.redis_port,
            db=config.redis_db,
            decode_responses=True,
        )

    def _k(self, suffix: str) -> str:
        """Apply optional namespace prefix to a Redis key."""
        return f"{self.config.key_prefix}{suffix}"

    def _session_keys(self, sid: str) -> dict[str, str]:
        """Return canonical Redis keys for a single `user_session`."""
        return {
            "session": self._k(f"session:{sid}"),
            "cart": self._k(f"cart:{sid}"),
            "views": self._k(f"session:{sid}:views"),
            "purchases": self._k(f"session:{sid}:purchases"),
            "events": self._k(f"session:{sid}:events"),
            "processed": self._k(f"session:{sid}:processed"),
            "event_log": self._k(f"session:{sid}:event_log"),
        }

    def ping(self) -> bool:
        """Verify Redis server connectivity."""
        return bool(self.client.ping())

    def flush_namespace(self) -> int:
        """Delete all keys belonging to the configured `key_prefix` (or flush DB if empty)."""
        if not self.config.key_prefix:
            self.client.flushdb()
            return -1
        deleted = 0
        pattern = f"{self.config.key_prefix}*"
        batch: list[str] = []
        for key in self.client.scan_iter(match=pattern, count=1000):
            batch.append(key)
            if len(batch) >= 500:
                deleted += int(self.client.delete(*batch))
                batch.clear()
        if batch:
            deleted += int(self.client.delete(*batch))
        return deleted

    def ingest_event(self, event: EcommerceEvent) -> ImportReport:
        """Ingest a single event idempotently, handling out-of-order arrivals."""
        return self.ingest_batch([event])

    def ingest_batch(
        self,
        events: Iterable[EcommerceEvent],
        load_stats: LoadStats | None = None,
    ) -> ImportReport:
        """Import and deterministically replay events into Redis in pipelined batches."""
        t0 = time.perf_counter()
        grouped: dict[str, list[EcommerceEvent]] = defaultdict(list)
        total_submitted = 0
        for ev in events:
            grouped[ev.user_session].append(ev)
            total_submitted += 1

        report = ImportReport(events_submitted=total_submitted)
        if not grouped:
            if load_stats is not None:
                self._record_load_stats(load_stats)
            report.elapsed_seconds = round(time.perf_counter() - t0, 4)
            return report

        session_ids = list(grouped.keys())
        batch_size = self.config.pipeline_session_batch

        for start in range(0, len(session_ids), batch_size):
            chunk_sids = session_ids[start : start + batch_size]
            self._ingest_session_chunk(chunk_sids, grouped, report)

        if load_stats is not None:
            self._record_load_stats(load_stats)

        report.elapsed_seconds = round(time.perf_counter() - t0, 4)
        return report

    def _record_load_stats(self, load_stats: LoadStats) -> None:
        """Persist CSV loader audit counts into `analytics:summary`."""
        summary_key = self._k("analytics:summary")
        pipe = self.client.pipeline(transaction=False)
        pipe.hset(
            summary_key,
            mapping={
                "last_csv_rows_read": load_stats.total_rows_read,
                "last_csv_skipped_null_session": load_stats.skipped_null_session,
                "last_csv_skipped_invalid_type": load_stats.skipped_invalid_event_type,
            },
        )
        pipe.execute()

    def _ingest_session_chunk(
        self,
        chunk_sids: list[str],
        grouped: dict[str, list[EcommerceEvent]],
        report: ImportReport,
    ) -> None:
        """Check idempotency, rehydrate existing sessions if needed, and write chunk."""
        check_pipe = self.client.pipeline(transaction=False)
        for sid in chunk_sids:
            keys = self._session_keys(sid)
            check_pipe.smembers(keys["processed"])
            check_pipe.hmget(keys["session"], "last_event_epoch_ms", "last_source_row")
        check_results = check_pipe.execute()

        # Filter new events per session and identify existing sessions needing rehydration.
        sessions_to_update: dict[str, list[EcommerceEvent]] = {}
        existing_sids: list[str] = []

        for idx, sid in enumerate(chunk_sids):
            processed_ids: set[str] = check_results[idx * 2] or set()
            prev_epoch_str, prev_row_str = check_results[idx * 2 + 1]

            # Deduplicate within the incoming batch itself before checking Redis.
            seen_in_batch: dict[str, EcommerceEvent] = {}
            for ev in grouped[sid]:
                if ev.source_event_id in processed_ids:
                    report.events_skipped_idempotent += 1
                    continue
                if ev.source_event_id in seen_in_batch:
                    report.events_skipped_idempotent += 1
                    continue
                seen_in_batch[ev.source_event_id] = ev

            if not seen_in_batch:
                continue

            new_events = list(seen_in_batch.values())
            sessions_to_update[sid] = new_events

            if processed_ids:
                existing_sids.append(sid)
                if prev_epoch_str is not None and prev_row_str is not None:
                    prev_key = (int(prev_epoch_str), int(prev_row_str))
                    if min(ev.sort_key() for ev in new_events) < prev_key:
                        report.out_of_order_replays += 1

        if not sessions_to_update:
            return

        # Rehydrate prior events only for sessions already present in Redis.
        existing_events_map: dict[str, list[EcommerceEvent]] = {}
        if existing_sids:
            rehydrate_pipe = self.client.pipeline(transaction=False)
            for sid in existing_sids:
                rehydrate_pipe.hgetall(self._session_keys(sid)["event_log"])
            raw_logs = rehydrate_pipe.execute()
            for sid, raw_map in zip(existing_sids, raw_logs):
                existing_events_map[sid] = [
                    EcommerceEvent.from_dict(json.loads(payload))
                    for payload in raw_map.values()
                ]

        write_pipe = self.client.pipeline(transaction=False)
        ttl = self.config.session_ttl_seconds

        for sid, new_events in sessions_to_update.items():
            combined = existing_events_map.get(sid, []) + new_events
            state = reconstruct_session(sid, combined)
            self._queue_session_write(write_pipe, state, new_events, ttl)
            report.events_applied += len(new_events)
            report.sessions_created_or_updated += 1

        write_pipe.execute()

    def _queue_session_write(
        self,
        pipe: redis.client.Pipeline,
        state: SessionState,
        new_events: list[EcommerceEvent],
        ttl: int,
    ) -> None:
        """Append Redis write commands for a reconstructed SessionState to a pipeline."""
        keys = self._session_keys(state.user_session)

        # 1. Core session metadata Hash
        pipe.hset(
            keys["session"],
            mapping={
                "user_session": state.user_session,
                "user_id": str(state.user_id),
                "user_ids_json": json.dumps(state.user_ids),
                "source_file": state.source_file,
                "first_event_time": state.first_event_time,
                "last_event_time": state.last_event_time,
                "last_event_epoch_ms": str(state.last_event_epoch_ms),
                "last_source_row": str(state.last_source_row),
                "last_source_event_id": state.last_source_event_id,
                "event_count": str(state.event_count),
                "view_count": str(state.view_count),
                "cart_count": str(state.cart_count),
                "remove_count": str(state.remove_count),
                "purchase_count": str(state.purchase_count),
                "orphan_remove_count": str(state.orphan_remove_count),
                "invalid_price_count": str(state.invalid_price_count),
                "cart_item_count": str(state.cart_item_count),
                "cart_distinct_products": str(state.cart_distinct_products),
                "cart_value": f"{state.cart_value:.2f}",
                "cart_value_status": state.cart_value_status,
                "has_purchase": "1" if state.has_purchase else "0",
                "session_outcome": state.session_outcome,
                "ttl_policy_seconds": str(ttl),
            },
        )

        # 2. Reconstructed cart Hash (`product_id` -> JSON CartItem)
        pipe.delete(keys["cart"])
        if state.cart_items:
            pipe.hset(
                keys["cart"],
                mapping={
                    str(pid): json.dumps(item.to_dict())
                    for pid, item in state.cart_items.items()
                },
            )

        # 3. Viewed products Sorted Set (`product_id` -> latest view timestamp ms)
        pipe.delete(keys["views"])
        if state.viewed_products:
            pipe.zadd(
                keys["views"],
                {str(pid): float(ts_ms) for pid, ts_ms in state.viewed_products.items()},
            )

        # 4. Purchases List (preserves multiplicity and same-second purchases)
        pipe.delete(keys["purchases"])
        if state.purchases:
            pipe.rpush(keys["purchases"], *[json.dumps(p.to_dict()) for p in state.purchases])

        # 5. Ordered provenance audit List
        pipe.delete(keys["events"])
        if state.ordered_events:
            pipe.rpush(keys["events"], *[json.dumps(ev) for ev in state.ordered_events])

        # 6. Idempotency Set + raw event_log Hash for deterministic out-of-order replay
        pipe.sadd(keys["processed"], *[ev.source_event_id for ev in new_events])
        pipe.hset(
            keys["event_log"],
            mapping={ev.source_event_id: json.dumps(ev.to_dict()) for ev in new_events},
        )

        # 7. Apply synchronized simulation TTL to all session keys
        for key_name in keys.values():
            pipe.expire(key_name, ttl)

        # 8. Group sessions by user_id
        for uid in state.user_ids:
            user_key = self._k(f"user:sessions:{uid}")
            pipe.sadd(user_key, state.user_session)
            pipe.expire(user_key, ttl)

        # 9. Global analytics (idempotent set membership + newly-applied event deltas)
        self._queue_analytics_update(pipe, state, new_events)

    def _queue_analytics_update(
        self,
        pipe: redis.client.Pipeline,
        state: SessionState,
        new_events: list[EcommerceEvent],
    ) -> None:
        """Update global analytics keys using only newly applied events."""
        sid = state.user_session
        k_all = self._k("analytics:sessions")
        k_purch = self._k("analytics:sessions_with_purchase")
        k_nopurch_cart = self._k("analytics:sessions_no_purchase_with_cart")
        k_browse = self._k("analytics:sessions_browse_only")
        k_top_cart = self._k("analytics:cart_top_products")
        k_summary = self._k("analytics:summary")

        pipe.sadd(k_all, sid)
        outcome_sets = {
            "purchased": k_purch,
            "no_purchase_with_cart": k_nopurch_cart,
            "browse_only": k_browse,
        }
        for outcome_name, set_key in outcome_sets.items():
            if outcome_name == state.session_outcome:
                pipe.sadd(set_key, sid)
            else:
                pipe.srem(set_key, sid)

        delta_counts = defaultdict(int)
        for ev in new_events:
            delta_counts[ev.event_type] += 1
            if ev.price < 0:
                delta_counts["invalid_price"] += 1
            if ev.event_type == "cart":
                pipe.zincrby(k_top_cart, 1, str(ev.product_id))

        pipe.hincrby(k_summary, "total_events", len(new_events))
        for field_name, inc in delta_counts.items():
            pipe.hincrby(k_summary, f"{field_name}_events", inc)

    def get_session(self, user_session: str, include_events: bool = True) -> dict[str, Any] | None:
        """Read reconstructed session, views, cart, purchases, and remaining TTL."""
        keys = self._session_keys(user_session)
        pipe = self.client.pipeline(transaction=False)
        pipe.hgetall(keys["session"])
        pipe.ttl(keys["session"])
        pipe.zrange(keys["views"], 0, -1, withscores=True)
        pipe.hgetall(keys["cart"])
        pipe.lrange(keys["purchases"], 0, -1)
        if include_events:
            pipe.lrange(keys["events"], 0, -1)
        results = pipe.execute()

        session_hash = results[0]
        if not session_hash:
            return None

        ttl_remaining = int(results[1])
        views_raw = results[2]
        cart_raw = results[3]
        purchases_raw = results[4]
        events_raw = results[5] if include_events else []

        cart_items = {
            int(pid): json.loads(payload) for pid, payload in sorted(cart_raw.items(), key=lambda kv: int(kv[0]))
        }
        viewed_products = [
            {"product_id": int(pid), "last_view_epoch_ms": int(score)}
            for pid, score in views_raw
        ]
        purchases = [json.loads(item) for item in purchases_raw]
        events_audit = [json.loads(item) for item in events_raw] if include_events else None

        session_data = dict(session_hash)
        session_data["user_id"] = int(session_data["user_id"])
        session_data["user_ids"] = json.loads(session_data["user_ids_json"])
        for int_field in (
            "event_count",
            "view_count",
            "cart_count",
            "remove_count",
            "purchase_count",
            "orphan_remove_count",
            "invalid_price_count",
            "cart_item_count",
            "cart_distinct_products",
            "ttl_policy_seconds",
        ):
            session_data[int_field] = int(session_data[int_field])
        session_data["cart_value"] = float(session_data["cart_value"])
        session_data["has_purchase"] = session_data["has_purchase"] == "1"

        return {
            "session": session_data,
            "ttl_remaining_seconds": ttl_remaining,
            "viewed_products": viewed_products,
            "cart_items": cart_items,
            "purchases": purchases,
            "events": events_audit,
        }

    def get_user_sessions(self, user_id: int) -> list[str]:
        """Return sorted list of `user_session` IDs indexed for a `user_id`."""
        user_key = self._k(f"user:sessions:{user_id}")
        return sorted(self.client.smembers(user_key))

    def refresh_ttl(self, user_session: str, ttl_seconds: int | None = None) -> bool:
        """Refresh TTL on all keys of an existing session; returns False if missing."""
        keys = self._session_keys(user_session)
        if not self.client.exists(keys["session"]):
            return False
        ttl = ttl_seconds if ttl_seconds is not None else self.config.session_ttl_seconds
        pipe = self.client.pipeline(transaction=False)
        for key_name in keys.values():
            pipe.expire(key_name, ttl)
        pipe.hset(keys["session"], "ttl_policy_seconds", str(ttl))
        pipe.execute()
        return True

    def invalidate_session(self, user_session: str) -> int:
        """Explicitly invalidate/delete all cached Redis keys for a session."""
        keys = self._session_keys(user_session)
        user_ids_raw = self.client.hget(keys["session"], "user_ids_json")
        pipe = self.client.pipeline(transaction=False)
        pipe.delete(*keys.values())
        if user_ids_raw:
            for uid in json.loads(user_ids_raw):
                pipe.srem(self._k(f"user:sessions:{uid}"), user_session)
        results = pipe.execute()
        return int(results[0])

    def get_analytics(self, top_n: int = 10) -> dict[str, Any]:
        """Fetch global session, event, top carted products, and purchase ratio analytics."""
        pipe = self.client.pipeline(transaction=False)
        pipe.scard(self._k("analytics:sessions"))
        pipe.scard(self._k("analytics:sessions_with_purchase"))
        pipe.scard(self._k("analytics:sessions_no_purchase_with_cart"))
        pipe.scard(self._k("analytics:sessions_browse_only"))
        pipe.hgetall(self._k("analytics:summary"))
        pipe.zrevrange(self._k("analytics:cart_top_products"), 0, top_n - 1, withscores=True)
        total_sess, purch_sess, nopurch_cart_sess, browse_sess, summary_raw, top_cart_raw = pipe.execute()

        total_sess = int(total_sess)
        purch_sess = int(purch_sess)
        nopurch_cart_sess = int(nopurch_cart_sess)
        browse_sess = int(browse_sess)
        purchase_ratio = round(purch_sess / total_sess, 6) if total_sess > 0 else 0.0

        summary = {k: int(v) for k, v in summary_raw.items()}
        top_cart_products = [
            {"product_id": int(pid), "cart_add_count": int(score)}
            for pid, score in top_cart_raw
        ]

        return {
            "total_sessions": total_sess,
            "sessions_with_purchase": purch_sess,
            "sessions_without_purchase_with_cart": nopurch_cart_sess,
            "sessions_browse_only": browse_sess,
            "sessions_without_purchase_total": total_sess - purch_sess,
            "purchase_session_ratio": purchase_ratio,
            "purchase_session_pct": round(purchase_ratio * 100, 2),
            "event_summary": summary,
            "top_carted_products": top_cart_products,
        }
