"""Ground-truth analytics computation directly from reconstructed SessionState objects."""

from __future__ import annotations

from collections import Counter
from typing import Any

from src.models import LoadStats, SessionState


def compute_ground_truth_analytics(
    sessions: dict[str, SessionState],
    load_stats: LoadStats | None = None,
    top_n: int = 10,
) -> dict[str, Any]:
    """Compute exact session, event, cart, and purchase metrics from source sessions."""
    total_sessions = len(sessions)
    outcome_counts = Counter(s.session_outcome for s in sessions.values())
    purch_sessions = outcome_counts["purchased"]
    nopurch_cart_sessions = outcome_counts["no_purchase_with_cart"]
    browse_sessions = outcome_counts["browse_only"]

    cart_product_counter: Counter[int] = Counter()
    total_events = 0
    view_events = 0
    cart_events = 0
    remove_events = 0
    purchase_events = 0
    orphan_remove_events = 0
    invalid_price_events = 0
    total_active_cart_value = 0.0
    nopurch_cart_value = 0.0

    for s in sessions.values():
        total_events += s.event_count
        view_events += s.view_count
        cart_events += s.cart_count
        remove_events += s.remove_count
        purchase_events += s.purchase_count
        orphan_remove_events += s.orphan_remove_count
        invalid_price_events += s.invalid_price_count
        total_active_cart_value += s.cart_value
        if s.session_outcome == "no_purchase_with_cart":
            nopurch_cart_value += s.cart_value
        for pid, cnt in s.cart_add_counts.items():
            cart_product_counter[pid] += cnt

    purchase_ratio = round(purch_sessions / total_sessions, 6) if total_sessions > 0 else 0.0
    top_cart_products = [
        {"product_id": pid, "cart_add_count": cnt}
        for pid, cnt in sorted(cart_product_counter.items(), key=lambda kv: (-kv[1], kv[0]))[:top_n]
    ]

    summary = {
        "total_events": total_events,
        "view_events": view_events,
        "cart_events": cart_events,
        "remove_from_cart_events": remove_events,
        "purchase_events": purchase_events,
        "orphan_remove_events": orphan_remove_events,
        "invalid_price_events": invalid_price_events,
    }
    if load_stats is not None:
        summary["last_csv_rows_read"] = load_stats.total_rows_read
        summary["last_csv_skipped_null_session"] = load_stats.skipped_null_session
        summary["last_csv_skipped_invalid_type"] = load_stats.skipped_invalid_event_type

    return {
        "total_sessions": total_sessions,
        "sessions_with_purchase": purch_sessions,
        "sessions_without_purchase_with_cart": nopurch_cart_sessions,
        "sessions_browse_only": browse_sessions,
        "sessions_without_purchase_total": total_sessions - purch_sessions,
        "purchase_session_ratio": purchase_ratio,
        "purchase_session_pct": round(purchase_ratio * 100, 2),
        "total_reconstructed_cart_value": round(total_active_cart_value, 2),
        "no_purchase_with_cart_value": round(nopurch_cart_value, 2),
        "event_summary": summary,
        "top_carted_products": top_cart_products,
    }
