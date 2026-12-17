"""Reconcile 100% of Redis session/cart states against raw source event reconstruction."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.analytics import compute_ground_truth_analytics
from src.config import AppConfig
from src.loader import load_events_from_csv
from src.reconstructor import reconstruct_all_sessions
from src.redis_store import RedisSessionStore


def reconcile(csv_path: Path, prefix: str = "", output_path: Path = Path("results/reconciliation_report.json")) -> dict:
    """Compare every reconstructed session and global metric in Redis against raw CSV truth."""
    events, load_stats = load_events_from_csv(csv_path)
    truth_sessions = reconstruct_all_sessions(events)
    truth_analytics = compute_ground_truth_analytics(truth_sessions, load_stats=load_stats, top_n=10)

    store = RedisSessionStore(AppConfig(key_prefix=prefix))
    redis_analytics = store.get_analytics(top_n=10)

    session_ids = sorted(truth_sessions.keys())
    mismatches: list[dict] = []
    checked_sessions = 0
    missing_in_redis = 0

    batch_size = 500
    for start in range(0, len(session_ids), batch_size):
        chunk = session_ids[start : start + batch_size]
        pipe = store.client.pipeline(transaction=False)
        for sid in chunk:
            keys = store._session_keys(sid)
            pipe.hgetall(keys["session"])
            pipe.hgetall(keys["cart"])
            pipe.zrange(keys["views"], 0, -1)
            pipe.lrange(keys["purchases"], 0, -1)
        res = pipe.execute()

        for idx, sid in enumerate(chunk):
            r_sess = res[idx * 4]
            r_cart_raw = res[idx * 4 + 1]
            r_views = res[idx * 4 + 2]
            r_purch_raw = res[idx * 4 + 3]

            truth = truth_sessions[sid]
            if not r_sess:
                missing_in_redis += 1
                mismatches.append({"user_session": sid, "reason": "missing_in_redis"})
                continue

            checked_sessions += 1
            diffs: list[str] = []

            if int(r_sess["user_id"]) != truth.user_id:
                diffs.append(f"user_id: {r_sess['user_id']} != {truth.user_id}")
            if json.loads(r_sess["user_ids_json"]) != truth.user_ids:
                diffs.append("user_ids_json mismatch")
            for field, truth_val in (
                ("event_count", truth.event_count),
                ("view_count", truth.view_count),
                ("cart_count", truth.cart_count),
                ("remove_count", truth.remove_count),
                ("purchase_count", truth.purchase_count),
                ("orphan_remove_count", truth.orphan_remove_count),
                ("invalid_price_count", truth.invalid_price_count),
                ("cart_item_count", truth.cart_item_count),
                ("cart_distinct_products", truth.cart_distinct_products),
            ):
                if int(r_sess[field]) != truth_val:
                    diffs.append(f"{field}: {r_sess[field]} != {truth_val}")

            if abs(float(r_sess["cart_value"]) - truth.cart_value) > 1e-6:
                diffs.append(f"cart_value: {r_sess['cart_value']} != {truth.cart_value}")
            if r_sess["session_outcome"] != truth.session_outcome:
                diffs.append(f"session_outcome: {r_sess['session_outcome']} != {truth.session_outcome}")
            if (r_sess["has_purchase"] == "1") != truth.has_purchase:
                diffs.append("has_purchase mismatch")

            # Compare cart items
            r_cart = {int(pid): json.loads(val) for pid, val in r_cart_raw.items()}
            t_cart = {pid: item.qty for pid, item in truth.cart_items.items()}
            r_cart_qty = {pid: item["qty"] for pid, item in r_cart.items()}
            if r_cart_qty != t_cart:
                diffs.append(f"cart_qty: {r_cart_qty} != {t_cart}")

            # Compare viewed product IDs
            if {int(p) for p in r_views} != set(truth.viewed_products.keys()):
                diffs.append("viewed_products set mismatch")

            # Compare purchase records count
            if len(r_purch_raw) != len(truth.purchases):
                diffs.append(f"purchases len: {len(r_purch_raw)} != {len(truth.purchases)}")

            if diffs:
                mismatches.append({"user_session": sid, "diffs": diffs})

    # Global analytics comparison
    analytics_diffs: list[str] = []
    for metric in (
        "total_sessions",
        "sessions_with_purchase",
        "sessions_without_purchase_with_cart",
        "sessions_browse_only",
        "sessions_without_purchase_total",
        "purchase_session_ratio",
        "top_carted_products",
    ):
        if redis_analytics[metric] != truth_analytics[metric]:
            analytics_diffs.append(f"{metric}: redis={redis_analytics[metric]} vs truth={truth_analytics[metric]}")

    for ev_metric in ("total_events", "view_events", "cart_events", "remove_from_cart_events", "purchase_events", "invalid_price_events"):
        if redis_analytics["event_summary"].get(ev_metric, 0) != truth_analytics["event_summary"].get(ev_metric, 0):
            analytics_diffs.append(
                f"event_summary.{ev_metric}: redis={redis_analytics['event_summary'].get(ev_metric)} "
                f"vs truth={truth_analytics['event_summary'].get(ev_metric)}"
            )

    report = {
        "total_source_sessions": len(truth_sessions),
        "checked_sessions_in_redis": checked_sessions,
        "missing_in_redis": missing_in_redis,
        "session_mismatch_count": len(mismatches),
        "session_match_rate_pct": round(((checked_sessions - len(mismatches)) / len(truth_sessions)) * 100, 4),
        "analytics_match": len(analytics_diffs) == 0,
        "analytics_diffs": analytics_diffs,
        "sample_mismatches": mismatches[:10],
        "ground_truth_analytics": truth_analytics,
        "redis_analytics": redis_analytics,
    }

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Reconcile Redis state against raw CSV ground truth.")
    parser.add_argument("--csv", type=Path, default=Path("data/2019-10-01_subset.csv"))
    parser.add_argument("--prefix", default="")
    parser.add_argument("--output", type=Path, default=Path("results/reconciliation_report.json"))
    args = parser.parse_args()

    report = reconcile(args.csv, prefix=args.prefix, output_path=args.output)
    summary = {k: v for k, v in report.items() if k not in ("ground_truth_analytics", "redis_analytics")}
    print(json.dumps(summary, indent=2))
    print(f"Saved full reconciliation report to {args.output}")


if __name__ == "__main__":
    main()
