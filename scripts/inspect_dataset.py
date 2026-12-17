"""Inspect schema, null counts, event types, date ranges, and edge cases in source CSVs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl


def inspect_csv(csv_path: Path, sample_days: bool = False) -> dict:
    """Profile a single REES46 monthly CSV file using Polars lazy execution."""
    lf = pl.scan_csv(csv_path)
    schema = {col: str(dtype) for col, dtype in lf.collect_schema().items()}

    summary_row = lf.select(
        [
            pl.len().alias("total_rows"),
            pl.col("event_time").min().alias("min_event_time"),
            pl.col("event_time").max().alias("max_event_time"),
            pl.col("user_id").n_unique().alias("unique_users"),
            pl.col("user_session").drop_nulls().n_unique().alias("unique_sessions"),
            pl.col("product_id").n_unique().alias("unique_products"),
            pl.col("price").min().alias("min_price"),
            pl.col("price").max().alias("max_price"),
            (pl.col("price") < 0).sum().alias("negative_price_rows"),
            (pl.col("price") == 0).sum().alias("zero_price_rows"),
        ]
    ).collect().to_dicts()[0]

    null_counts_row = lf.null_count().collect().to_dicts()[0]
    event_types = (
        lf.group_by("event_type")
        .len()
        .sort("len", descending=True)
        .collect()
        .to_dicts()
    )

    result: dict = {
        "file": csv_path.name,
        "size_bytes": csv_path.stat().st_size,
        "schema": schema,
        "summary": summary_row,
        "null_counts": null_counts_row,
        "event_types": {row["event_type"]: row["len"] for row in event_types},
    }

    if sample_days:
        daily = (
            lf.with_columns(pl.col("event_time").str.slice(0, 10).alias("date"))
            .group_by("date")
            .agg(
                [
                    pl.len().alias("rows"),
                    pl.col("user_session").drop_nulls().n_unique().alias("sessions"),
                    (pl.col("event_type") == "view").sum().alias("view"),
                    (pl.col("event_type") == "cart").sum().alias("cart"),
                    (pl.col("event_type") == "remove_from_cart").sum().alias("remove_from_cart"),
                    (pl.col("event_type") == "purchase").sum().alias("purchase"),
                ]
            )
            .sort("date")
            .collect()
            .to_dicts()
        )
        result["daily_breakdown"] = daily

    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect e-commerce CSV dataset files.")
    parser.add_argument(
        "--files",
        nargs="+",
        default=["2019-Oct.csv", "2019-Nov.csv", "2019-Dec.csv", "2020-Jan.csv", "2020-Feb.csv"],
        help="CSV files to inspect.",
    )
    parser.add_argument("--detail-file", default="2019-Oct.csv", help="File to compute daily breakdown for.")
    parser.add_argument("--output", type=Path, default=Path("results/dataset_inspection.json"))
    args = parser.parse_args()

    reports = []
    for file_str in args.files:
        path = Path(file_str)
        if not path.exists():
            print(f"Skipping missing file: {path}")
            continue
        include_daily = path.name == Path(args.detail_file).name
        info = inspect_csv(path, sample_days=include_daily)
        reports.append(info)
        s = info["summary"]
        print(
            f"{info['file']:14s} | rows={s['total_rows']:,} | users={s['unique_users']:,} "
            f"| sessions={s['unique_sessions']:,} | null_session={info['null_counts']['user_session']} "
            f"| neg_price={s['negative_price_rows']} | {s['min_event_time']} -> {s['max_event_time']}"
        )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({"files": reports}, indent=2), encoding="utf-8")
    print(f"Saved inspection report to {args.output}")


if __name__ == "__main__":
    main()
