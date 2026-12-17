"""Pure, deterministic event-replay engine for session and cart reconstruction."""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from src.models import CartItem, EcommerceEvent, PurchaseRecord, SessionState


def reconstruct_session(user_session: str, events: Iterable[EcommerceEvent]) -> SessionState:
    """Reconstruct complete session and cart state from raw events for one session.

    Guarantees:
    - Idempotent across duplicate `source_event_id` entries.
    - Deterministic ordering via `(event_epoch_ms, source_row)` even for same-second events.
    - Non-negative cart quantities (`remove_from_cart` on empty cart increments
      `orphan_remove_count` instead of producing negative item counts).
    - Negative prices (`price < 0`) are flagged and excluded from cart monetary total.
    """
    unique_by_id: dict[str, EcommerceEvent] = {}
    for ev in events:
        if ev.user_session != user_session:
            raise ValueError(f"Mismatched user_session {ev.user_session!r} for {user_session!r}")
        unique_by_id[ev.source_event_id] = ev

    ordered = sorted(unique_by_id.values(), key=lambda e: e.sort_key())
    if not ordered:
        raise ValueError(f"Cannot reconstruct empty event list for session {user_session!r}")

    user_ids_seen: list[int] = []
    user_id_set: set[int] = set()
    viewed_products: dict[int, int] = {}
    cart_items: dict[int, CartItem] = {}
    purchases: list[PurchaseRecord] = []
    cart_add_counts: dict[int, int] = defaultdict(int)
    ordered_audit: list[dict] = []

    view_count = 0
    cart_count = 0
    remove_count = 0
    purchase_count = 0
    orphan_remove_count = 0
    invalid_price_count = 0

    for ev in ordered:
        if ev.user_id not in user_id_set:
            user_id_set.add(ev.user_id)
            user_ids_seen.append(ev.user_id)

        price_valid = ev.price >= 0.0
        if not price_valid:
            invalid_price_count += 1

        if ev.event_type == "view":
            view_count += 1
            viewed_products[ev.product_id] = ev.event_epoch_ms

        elif ev.event_type == "cart":
            cart_count += 1
            cart_add_counts[ev.product_id] += 1
            existing = cart_items.get(ev.product_id)
            if existing is None:
                cart_items[ev.product_id] = CartItem(
                    product_id=ev.product_id,
                    qty=1,
                    unit_price=ev.price,
                    price_valid=price_valid,
                    brand=ev.brand,
                    category_id=ev.category_id,
                    category_code=ev.category_code,
                    last_event_time=ev.event_time,
                    source_event_ids=[ev.source_event_id],
                )
            else:
                existing.qty += 1
                existing.unit_price = ev.price
                existing.price_valid = price_valid
                if ev.brand is not None:
                    existing.brand = ev.brand
                if ev.category_code is not None:
                    existing.category_code = ev.category_code
                existing.last_event_time = ev.event_time
                existing.source_event_ids.append(ev.source_event_id)

        elif ev.event_type == "remove_from_cart":
            remove_count += 1
            existing = cart_items.get(ev.product_id)
            if existing is None or existing.qty <= 0:
                orphan_remove_count += 1
            else:
                existing.qty -= 1
                existing.last_event_time = ev.event_time
                existing.source_event_ids.append(ev.source_event_id)
                if existing.qty == 0:
                    del cart_items[ev.product_id]

        elif ev.event_type == "purchase":
            purchase_count += 1
            purchases.append(
                PurchaseRecord(
                    source_event_id=ev.source_event_id,
                    event_time=ev.event_time,
                    product_id=ev.product_id,
                    price=ev.price,
                    price_valid=price_valid,
                    brand=ev.brand,
                    category_id=ev.category_id,
                    category_code=ev.category_code,
                )
            )

        ordered_audit.append(
            {
                "source_event_id": ev.source_event_id,
                "event_time": ev.event_time,
                "event_type": ev.event_type,
                "product_id": ev.product_id,
                "price": ev.price,
                "user_id": ev.user_id,
            }
        )

    cart_item_count = sum(item.qty for item in cart_items.values())
    cart_distinct_products = len(cart_items)
    has_invalid_cart_price = any(not item.price_valid for item in cart_items.values())
    cart_value = round(sum(item.line_total() for item in cart_items.values()), 2)
    cart_value_status = "partial_invalid_price" if has_invalid_cart_price else "valid"

    has_purchase = purchase_count > 0
    if has_purchase:
        session_outcome = "purchased"
    elif cart_count > 0 or cart_item_count > 0:
        # Indicates a session ending without purchase, NOT definitive proof of abandonment.
        session_outcome = "no_purchase_with_cart"
    else:
        session_outcome = "browse_only"

    first_ev = ordered[0]
    last_ev = ordered[-1]

    return SessionState(
        user_session=user_session,
        user_id=user_ids_seen[0],
        user_ids=user_ids_seen,
        source_file=first_ev.source_file,
        first_event_time=first_ev.event_time,
        last_event_time=last_ev.event_time,
        last_event_epoch_ms=last_ev.event_epoch_ms,
        last_source_row=last_ev.source_row,
        last_source_event_id=last_ev.source_event_id,
        event_count=len(ordered),
        view_count=view_count,
        cart_count=cart_count,
        remove_count=remove_count,
        purchase_count=purchase_count,
        orphan_remove_count=orphan_remove_count,
        invalid_price_count=invalid_price_count,
        viewed_products=viewed_products,
        cart_items=cart_items,
        purchases=purchases,
        cart_item_count=cart_item_count,
        cart_distinct_products=cart_distinct_products,
        cart_value=cart_value,
        cart_value_status=cart_value_status,
        has_purchase=has_purchase,
        session_outcome=session_outcome,
        cart_add_counts=dict(cart_add_counts),
        ordered_events=ordered_audit,
    )


def reconstruct_all_sessions(events: Iterable[EcommerceEvent]) -> dict[str, SessionState]:
    """Group events by `user_session` and reconstruct every session deterministically."""
    grouped: dict[str, list[EcommerceEvent]] = defaultdict(list)
    for ev in events:
        grouped[ev.user_session].append(ev)
    return {
        sid: reconstruct_session(sid, sess_events)
        for sid, sess_events in grouped.items()
    }
