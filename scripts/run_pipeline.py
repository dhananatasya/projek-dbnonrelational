"""End-to-end import, idempotency verification, and analytics export pipeline."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import AppConfig
from src.loader import load_events_from_csv
from src.redis_store import RedisSessionStore


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full subset import + idempotent replay check.")
    parser.add_argument("--csv", type=Path, default=Path("data/2019-10-01_subset.csv"))
    parser.add_argument("--ttl", type=int, default=3600, help="Simulation TTL in seconds")
    parser.add_argument("--prefix", default="", help="Redis key prefix")
    parser.add_argument("--results-dir", type=Path, default=Path("results"))
    args = parser.parse_args()

    config = AppConfig(key_prefix=args.prefix, session_ttl_seconds=args.ttl)
    store = RedisSessionStore(config)
    assert store.ping(), "Redis is not reachable"

    store.flush_namespace()
    events, load_stats = load_events_from_csv(args.csv)

    first_import = store.ingest_batch(events, load_stats=load_stats)
    second_import = store.ingest_batch(events, load_stats=load_stats)
    analytics = store.get_analytics(top_n=10)
    redis_info = store.client.info("memory")

    report = {
        "csv_file": str(args.csv),
        "ttl_policy_seconds": args.ttl,
        "load_stats": asdict(load_stats),
        "first_import": asdict(first_import),
        "second_idempotent_replay": asdict(second_import),
        "redis_memory": {
            "used_memory_bytes": redis_info.get("used_memory"),
            "used_memory_human": redis_info.get("used_memory_human"),
            "used_memory_peak_human": redis_info.get("used_memory_peak_human"),
            "dbsize_keys": store.client.dbsize(),
        },
        "analytics": analytics,
    }

    args.results_dir.mkdir(parents=True, exist_ok=True)
    out_path = args.results_dir / "pipeline_report.json"
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"\nSaved pipeline report to {out_path}")


if __name__ == "__main__":
    main()
