"""CSV loader with deterministic provenance IDs and explicit anomaly accounting."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path

from src.models import VALID_EVENT_TYPES, EcommerceEvent, LoadStats


def parse_utc_epoch_ms(event_time_str: str) -> int:
    """Parse 'YYYY-MM-DD HH:MM:SS UTC' (or ISO-8601) into UTC epoch milliseconds."""
    cleaned = event_time_str.strip()
    if cleaned.endswith(" UTC"):
        cleaned = cleaned[:-4]
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def load_events_from_csv(
    csv_path: Path,
    default_source_file: str | None = None,
    limit: int | None = None,
) -> tuple[list[EcommerceEvent], LoadStats]:
    """Load events from a subset CSV (or raw monthly CSV) without fabricating missing keys.

    Rows missing `user_session` are counted in `LoadStats.skipped_null_session` and
    excluded from session reconstruction rather than inventing synthetic session IDs.
    """
    events: list[EcommerceEvent] = []
    stats = LoadStats()
    fallback_source = default_source_file or csv_path.name

    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for line_idx, row in enumerate(reader, start=1):
            if limit is not None and stats.total_rows_read >= limit:
                break
            stats.total_rows_read += 1

            user_session = (row.get("user_session") or "").strip()
            if not user_session:
                stats.skipped_null_session += 1
                continue

            event_type = (row.get("event_type") or "").strip()
            if event_type not in VALID_EVENT_TYPES:
                stats.skipped_invalid_event_type += 1
                continue

            source_file = (row.get("source_file") or fallback_source).strip()
            raw_source_row = row.get("source_row")
            source_row = int(raw_source_row) if raw_source_row else line_idx
            source_event_id = f"{source_file}:{source_row}"

            event_time = row["event_time"].strip()
            category_code = (row.get("category_code") or "").strip() or None
            brand = (row.get("brand") or "").strip() or None

            events.append(
                EcommerceEvent(
                    source_file=source_file,
                    source_row=source_row,
                    source_event_id=source_event_id,
                    event_time=event_time,
                    event_epoch_ms=parse_utc_epoch_ms(event_time),
                    event_type=event_type,
                    product_id=int(row["product_id"]),
                    category_id=int(row["category_id"]),
                    category_code=category_code,
                    brand=brand,
                    price=float(row["price"]),
                    user_id=int(row["user_id"]),
                    user_session=user_session,
                )
            )
            stats.valid_events += 1

    return events, stats
