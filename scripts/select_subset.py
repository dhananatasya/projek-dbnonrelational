"""Deterministically select a time-bounded subset from a single monthly CSV file.

Preserves original row numbers (`source_row`) and `source_file` for full audit
traceability back to the raw dataset without synthesizing any missing fields.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import polars as pl


def select_subset(
    source_csv: Path,
    start_prefix: str,
    end_prefix: str | None,
    output_csv: Path,
    manifest_json: Path,
    reason: str,
) -> dict:
    """Filter rows from a single CSV by UTC date/time prefix and record provenance."""
    lf = pl.scan_csv(source_csv).with_row_index("source_row", offset=1)
    rows_before = lf.select(pl.len()).collect().item()

    if end_prefix is None:
        filtered = lf.filter(pl.col("event_time").str.starts_with(start_prefix))
        date_range_label = f"{start_prefix} 00:00:00 UTC .. {start_prefix} 23:59:59 UTC"
    else:
        filtered = lf.filter(
            (pl.col("event_time") >= f"{start_prefix} 00:00:00 UTC")
            & (pl.col("event_time") <= f"{end_prefix} 23:59:59 UTC")
        )
        date_range_label = f"{start_prefix} 00:00:00 UTC .. {end_prefix} 23:59:59 UTC"

    df = filtered.with_columns(pl.lit(source_csv.name).alias("source_file")).collect()
    rows_after = len(df)

    # Check boundary spillover against next day if single day selected
    boundary_sessions = 0
    if end_prefix is None:
        in_window_sessions = set(
            df.filter(pl.col("user_session").is_not_null())["user_session"].unique().to_list()
        )
        outside_df = (
            lf.filter(~pl.col("event_time").str.starts_with(start_prefix) & pl.col("user_session").is_not_null())
            .select(pl.col("user_session").unique())
            .collect()
        )
        outside_sessions = set(outside_df["user_session"].to_list())
        boundary_sessions = len(in_window_sessions & outside_sessions)

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    df.write_csv(output_csv)

    digest = hashlib.sha256(output_csv.read_bytes()).hexdigest()
    event_counts = {
        row["event_type"]: row["len"]
        for row in df.group_by("event_type").len().to_dicts()
    }

    manifest = {
        "source_file": source_csv.name,
        "output_subset_file": str(output_csv),
        "date_range_utc": date_range_label,
        "min_event_time_in_subset": df["event_time"].min(),
        "max_event_time_in_subset": df["event_time"].max(),
        "rows_before_selection": rows_before,
        "rows_after_selection": rows_after,
        "selection_ratio_pct": round((rows_after / rows_before) * 100, 4),
        "unique_users": df["user_id"].n_unique(),
        "unique_sessions_non_null": df.filter(pl.col("user_session").is_not_null())["user_session"].n_unique(),
        "null_user_session_rows": df["user_session"].null_count(),
        "negative_price_rows": int((df["price"] < 0).sum()),
        "zero_price_rows": int((df["price"] == 0).sum()),
        "sessions_spanning_outside_window": boundary_sessions,
        "event_type_counts": event_counts,
        "selection_reason": reason,
        "subset_sha256": digest,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    manifest_json.parent.mkdir(parents=True, exist_ok=True)
    manifest_json.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Select deterministic subset from a single monthly CSV.")
    parser.add_argument("--source", type=Path, default=Path("2019-Oct.csv"))
    parser.add_argument("--start-date", default="2019-10-01", help="YYYY-MM-DD UTC prefix.")
    parser.add_argument("--end-date", default=None, help="Optional inclusive YYYY-MM-DD end date.")
    parser.add_argument("--output", type=Path, default=Path("data/2019-10-01_subset.csv"))
    parser.add_argument("--manifest", type=Path, default=Path("data/2019-10-01_manifest.json"))
    parser.add_argument(
        "--reason",
        default=(
            "Memilih 1 hari penuh pertama (2019-10-01 UTC) dari berkas tunggal 2019-Oct.csv "
            "(142.414 baris dari 4.102.283 baris; ~29,3 ribu sesi) agar seluruh tipe event "
            "(view, cart, remove_from_cart, purchase), kasus timestamp sama, harga negatif/nol, "
            "dan uji beban multi-konkurensi dapat dijalankan deterministik pada perangkat lokal "
            "tanpa mencampur berkas antarbulan."
        ),
    )
    args = parser.parse_args()

    manifest = select_subset(
        source_csv=args.source,
        start_prefix=args.start_date,
        end_prefix=args.end_date,
        output_csv=args.output,
        manifest_json=args.manifest,
        reason=args.reason,
    )
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
