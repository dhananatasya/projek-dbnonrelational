"""Multi-concurrency Redis load benchmark and chart generator."""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
import time
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import matplotlib.pyplot as plt
import redis

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import AppConfig
from src.loader import load_events_from_csv
from src.redis_store import RedisSessionStore


def percentile(sorted_vals: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile on sorted millisecond latencies."""
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def summarize_latencies(latencies_ms: list[float], elapsed_sec: float, errors: int) -> dict:
    """Return throughput, error count, and latency percentile statistics."""
    ordered = sorted(latencies_ms)
    total_ops = len(ordered) + errors
    return {
        "total_ops": total_ops,
        "success_ops": len(ordered),
        "errors": errors,
        "elapsed_seconds": round(elapsed_sec, 4),
        "throughput_ops_sec": round(total_ops / elapsed_sec, 2) if elapsed_sec > 0 else 0.0,
        "avg_ms": round(statistics.mean(ordered), 3) if ordered else 0.0,
        "p50_ms": round(percentile(ordered, 50), 3),
        "p95_ms": round(percentile(ordered, 95), 3),
        "p99_ms": round(percentile(ordered, 99), 3),
        "max_ms": round(max(ordered), 3) if ordered else 0.0,
    }


def run_read_benchmark(
    pool: redis.ConnectionPool,
    session_ids: list[str],
    concurrency: int,
    total_ops: int,
) -> dict:
    """Benchmark concurrent `get_session` reads across real session IDs."""
    rng = random.Random(42 + concurrency)
    sampled = [rng.choice(session_ids) for _ in range(total_ops)]
    chunk_size = max(1, total_ops // concurrency)
    chunks = [sampled[i : i + chunk_size] for i in range(0, total_ops, chunk_size)]

    def worker(sids: list[str]) -> tuple[list[float], int]:
        client = redis.Redis(connection_pool=pool)
        store = RedisSessionStore(AppConfig(), client=client)
        lats: list[float] = []
        errs = 0
        for sid in sids:
            t0 = time.perf_counter()
            try:
                res = store.get_session(sid, include_events=False)
                if res is None:
                    errs += 1
            except Exception:
                errs += 1
            lats.append((time.perf_counter() - t0) * 1000.0)
        return lats, errs

    all_lats: list[float] = []
    total_errors = 0
    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        futures = [ex.submit(worker, chunk) for chunk in chunks]
        for fut in as_completed(futures):
            lats, errs = fut.result()
            all_lats.extend(lats)
            total_errors += errs
    elapsed = time.perf_counter() - t_start
    return {"concurrency": concurrency, **summarize_latencies(all_lats, elapsed, total_errors)}


def run_write_benchmark(
    pool: redis.ConnectionPool,
    events: list,
    concurrency: int,
    total_ops: int,
) -> dict:
    """Benchmark concurrent single-event idempotent ingestion into isolated prefix."""
    prefix = f"bench_c{concurrency}:"
    setup_store = RedisSessionStore(AppConfig(key_prefix=prefix, session_ttl_seconds=600), client=redis.Redis(connection_pool=pool))
    setup_store.flush_namespace()

    subset = events[:total_ops]
    # Partition by user_session so concurrent workers never race on the same session key.
    chunks: list[list] = [[] for _ in range(concurrency)]
    for ev in subset:
        bucket = zlib.crc32(ev.user_session.encode("utf-8")) % concurrency
        chunks[bucket].append(ev)
    chunks = [c for c in chunks if c]

    def worker(ev_chunk: list) -> tuple[list[float], int]:
        client = redis.Redis(connection_pool=pool)
        store = RedisSessionStore(AppConfig(key_prefix=prefix, session_ttl_seconds=600), client=client)
        lats: list[float] = []
        errs = 0
        for ev in ev_chunk:
            t0 = time.perf_counter()
            try:
                store.ingest_event(ev)
            except Exception:
                errs += 1
            lats.append((time.perf_counter() - t0) * 1000.0)
        return lats, errs

    all_lats: list[float] = []
    total_errors = 0
    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        futures = [ex.submit(worker, chunk) for chunk in chunks]
        for fut in as_completed(futures):
            lats, errs = fut.result()
            all_lats.extend(lats)
            total_errors += errs
    elapsed = time.perf_counter() - t_start
    setup_store.flush_namespace()
    return {"concurrency": concurrency, **summarize_latencies(all_lats, elapsed, total_errors)}


def generate_charts(load_results: dict, analytics_path: Path, out_dir: Path) -> None:
    """Render clean PNG charts for load benchmarks and dataset analytics."""
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Load test charts (throughput + latency)
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    read_rows = load_results["read_workload"]
    write_rows = load_results["write_workload"]

    concs = [r["concurrency"] for r in read_rows]
    axes[0].plot(concs, [r["throughput_ops_sec"] for r in read_rows], marker="o", linewidth=2, label="Read (get_session)")
    axes[0].plot(concs, [w["throughput_ops_sec"] for w in write_rows], marker="s", linewidth=2, label="Write (ingest_event)")
    axes[0].set_title("Redis Throughput vs Concurrency")
    axes[0].set_xlabel("Concurrency (Worker Threads)")
    axes[0].set_ylabel("Throughput (ops/sec)")
    axes[0].set_xticks(concs)
    axes[0].grid(True, linestyle="--", alpha=0.5)
    axes[0].legend()

    axes[1].plot(concs, [r["p50_ms"] for r in read_rows], marker="o", label="Read p50 (ms)")
    axes[1].plot(concs, [r["p95_ms"] for r in read_rows], marker="o", linestyle="--", label="Read p95 (ms)")
    axes[1].plot(concs, [w["p50_ms"] for w in write_rows], marker="s", label="Write p50 (ms)")
    axes[1].plot(concs, [w["p95_ms"] for w in write_rows], marker="s", linestyle="--", label="Write p95 (ms)")
    axes[1].set_title("Redis Latency (p50 & p95) vs Concurrency")
    axes[1].set_xlabel("Concurrency (Worker Threads)")
    axes[1].set_ylabel("Latency (ms)")
    axes[1].set_xticks(concs)
    axes[1].grid(True, linestyle="--", alpha=0.5)
    axes[1].legend()

    fig.tight_layout()
    fig.savefig(out_dir / "load_test_charts.png", dpi=150)
    plt.close(fig)

    # 2. Analytics charts (if pipeline_report.json exists)
    if analytics_path.exists():
        data = json.loads(analytics_path.read_text(encoding="utf-8"))["analytics"]
        fig, axes = plt.subplots(1, 3, figsize=(15, 4.5))

        ev_sum = data["event_summary"]
        ev_labels = ["view", "cart", "remove_from_cart", "purchase"]
        ev_vals = [ev_sum.get(f"{k}_events", 0) for k in ev_labels]
        axes[0].bar(ev_labels, ev_vals, color=["#3b82f6", "#10b981", "#f59e0b", "#ef4444"])
        axes[0].set_title("Event Distribution (2019-10-01)")
        axes[0].set_ylabel("Event Count")
        axes[0].tick_params(axis="x", rotation=15)

        out_labels = ["Purchased", "No Purchase\n(with Cart)", "Browse Only"]
        out_vals = [
            data["sessions_with_purchase"],
            data["sessions_without_purchase_with_cart"],
            data["sessions_browse_only"],
        ]
        axes[1].bar(out_labels, out_vals, color=["#10b981", "#f59e0b", "#64748b"])
        axes[1].set_title("Session Outcomes (n=29,361)")
        axes[1].set_ylabel("Sessions")

        top_prods = data["top_carted_products"][:8]
        p_labels = [str(item["product_id"]) for item in top_prods][::-1]
        p_vals = [item["cart_add_count"] for item in top_prods][::-1]
        axes[2].barh(p_labels, p_vals, color="#6366f1")
        axes[2].set_title("Top 8 Carted Products")
        axes[2].set_xlabel("Cart Add Events")

        fig.tight_layout()
        fig.savefig(out_dir / "analytics_charts.png", dpi=150)
        plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Redis load tests across concurrency levels.")
    parser.add_argument("--csv", type=Path, default=Path("data/2019-10-01_subset.csv"))
    parser.add_argument("--concurrencies", nargs="+", type=int, default=[1, 4, 8, 16])
    parser.add_argument("--read-ops", type=int, default=4000)
    parser.add_argument("--write-ops", type=int, default=1200)
    parser.add_argument("--output", type=Path, default=Path("results/load_test_results.json"))
    args = parser.parse_args()

    events, _ = load_events_from_csv(args.csv)
    session_ids = sorted({ev.user_session for ev in events})
    # Pick events belonging to distinct sessions in write benchmark to measure realistic multi-session writes
    # without artificial single-key lock contention, while preserving source events.
    pool = redis.ConnectionPool(host="localhost", port=6379, db=0, decode_responses=True, max_connections=64)

    read_results = [
        run_read_benchmark(pool, session_ids, concurrency=c, total_ops=args.read_ops)
        for c in args.concurrencies
    ]
    write_results = [
        run_write_benchmark(pool, events, concurrency=c, total_ops=args.write_ops)
        for c in args.concurrencies
    ]

    results = {
        "read_ops_per_level": args.read_ops,
        "write_ops_per_level": args.write_ops,
        "read_workload": read_results,
        "write_workload": write_results,
    }

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(results, indent=2), encoding="utf-8")
    generate_charts(results, args.output.parent / "pipeline_report.json", args.output.parent)
    print(json.dumps(results, indent=2))
    print(f"Saved load test results and charts to {args.output.parent}")


if __name__ == "__main__":
    main()
