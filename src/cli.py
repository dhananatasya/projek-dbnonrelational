"""Command-line interface for importing, querying, and managing Redis session/cart state."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from src.config import AppConfig
from src.loader import load_events_from_csv
from src.redis_store import RedisSessionStore


def build_store(args: argparse.Namespace) -> RedisSessionStore:
    """Instantiate RedisSessionStore using CLI overrides and env defaults."""
    base = AppConfig.from_env()
    config = AppConfig(
        redis_host=args.host or base.redis_host,
        redis_port=args.port or base.redis_port,
        redis_db=args.db if args.db is not None else base.redis_db,
        key_prefix=args.prefix if args.prefix is not None else base.key_prefix,
        session_ttl_seconds=args.ttl if getattr(args, "ttl", None) is not None else base.session_ttl_seconds,
        pipeline_session_batch=base.pipeline_session_batch,
    )
    return RedisSessionStore(config)


def main() -> None:
    parser = argparse.ArgumentParser(description="E-commerce Redis Session & Cart Prototype CLI")
    parser.add_argument("--host", default=None, help="Redis host (default: localhost)")
    parser.add_argument("--port", type=int, default=None, help="Redis port (default: 6379)")
    parser.add_argument("--db", type=int, default=None, help="Redis DB index (default: 0)")
    parser.add_argument("--prefix", default=None, help="Optional Redis key prefix")

    sub = parser.add_subparsers(dest="command", required=True)

    p_ingest = sub.add_parser("ingest", help="Import events from CSV into Redis")
    p_ingest.add_argument("--csv", type=Path, default=Path("data/2019-10-01_subset.csv"))
    p_ingest.add_argument("--ttl", type=int, default=3600, help="Simulation TTL in seconds")
    p_ingest.add_argument("--limit", type=int, default=None, help="Optional max rows to read")
    p_ingest.add_argument("--flush", action="store_true", help="Flush namespace before import")

    p_sess = sub.add_parser("session", help="Inspect reconstructed session and cart from Redis")
    p_sess.add_argument("user_session", help="Target user_session UUID")
    p_sess.add_argument("--no-events", action="store_true", help="Omit full event audit list")

    p_user = sub.add_parser("user", help="List all sessions grouped under a user_id")
    p_user.add_argument("user_id", type=int, help="Target user_id")

    p_inv = sub.add_parser("invalidate", help="Invalidate/delete cached Redis keys for a session")
    p_inv.add_argument("user_session", help="Target user_session UUID")

    p_ttl = sub.add_parser("refresh-ttl", help="Refresh simulation TTL for an existing session")
    p_ttl.add_argument("user_session", help="Target user_session UUID")
    p_ttl.add_argument("--ttl", type=int, default=3600, help="New TTL in seconds")

    p_ana = sub.add_parser("analytics", help="Display Redis analytics summary")
    p_ana.add_argument("--top", type=int, default=10, help="Top N carted products")

    args = parser.parse_args()
    store = build_store(args)

    if args.command == "ingest":
        if args.flush:
            store.flush_namespace()
        events, load_stats = load_events_from_csv(args.csv, limit=args.limit)
        report = store.ingest_batch(events, load_stats=load_stats)
        print(json.dumps({"load_stats": asdict(load_stats), "import_report": asdict(report)}, indent=2))

    elif args.command == "session":
        data = store.get_session(args.user_session, include_events=not args.no_events)
        if data is None:
            print(json.dumps({"error": "Session not found or expired", "user_session": args.user_session}, indent=2))
        else:
            print(json.dumps(data, indent=2))

    elif args.command == "user":
        sids = store.get_user_sessions(args.user_id)
        summaries = []
        for sid in sids:
            detail = store.get_session(sid, include_events=False)
            if detail:
                summaries.append(
                    {
                        "user_session": sid,
                        "session_outcome": detail["session"]["session_outcome"],
                        "event_count": detail["session"]["event_count"],
                        "cart_item_count": detail["session"]["cart_item_count"],
                        "cart_value": detail["session"]["cart_value"],
                        "purchase_count": detail["session"]["purchase_count"],
                        "ttl_remaining_seconds": detail["ttl_remaining_seconds"],
                    }
                )
        print(json.dumps({"user_id": args.user_id, "session_count": len(sids), "sessions": summaries}, indent=2))

    elif args.command == "invalidate":
        deleted = store.invalidate_session(args.user_session)
        print(json.dumps({"user_session": args.user_session, "deleted_keys": deleted}, indent=2))

    elif args.command == "refresh-ttl":
        ok = store.refresh_ttl(args.user_session, ttl_seconds=args.ttl)
        print(json.dumps({"user_session": args.user_session, "refreshed": ok, "ttl": args.ttl}, indent=2))

    elif args.command == "analytics":
        print(json.dumps(store.get_analytics(top_n=args.top), indent=2))


if __name__ == "__main__":
    main()
