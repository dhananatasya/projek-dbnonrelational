"""Typed domain models for raw e-commerce events, cart items, and session states."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

VALID_EVENT_TYPES = frozenset({"view", "cart", "remove_from_cart", "purchase"})


@dataclass(frozen=True)
class EcommerceEvent:
    """Single immutable event row traceable back to its source CSV line."""

    source_file: str
    source_row: int
    source_event_id: str
    event_time: str
    event_epoch_ms: int
    event_type: str
    product_id: int
    category_id: int
    category_code: str | None
    brand: str | None
    price: float
    user_id: int
    user_session: str

    def sort_key(self) -> tuple[int, int]:
        """Deterministic replay order: event timestamp (ms) then original CSV row."""
        return (self.event_epoch_ms, self.source_row)

    def to_dict(self) -> dict[str, Any]:
        """Serialize event for staging/event_log persistence in Redis."""
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "EcommerceEvent":
        """Rehydrate an EcommerceEvent from stored JSON dictionary."""
        return cls(
            source_file=str(data["source_file"]),
            source_row=int(data["source_row"]),
            source_event_id=str(data["source_event_id"]),
            event_time=str(data["event_time"]),
            event_epoch_ms=int(data["event_epoch_ms"]),
            event_type=str(data["event_type"]),
            product_id=int(data["product_id"]),
            category_id=int(data["category_id"]),
            category_code=data.get("category_code"),
            brand=data.get("brand"),
            price=float(data["price"]),
            user_id=int(data["user_id"]),
            user_session=str(data["user_session"]),
        )


@dataclass
class CartItem:
    """Reconstructed active item inside a session cart."""

    product_id: int
    qty: int
    unit_price: float
    price_valid: bool
    brand: str | None
    category_id: int
    category_code: str | None
    last_event_time: str
    source_event_ids: list[str] = field(default_factory=list)

    def line_total(self) -> float:
        """Return monetary subtotal if price is valid (>= 0), else 0.0."""
        return round(self.qty * self.unit_price, 2) if self.price_valid else 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class PurchaseRecord:
    """Single purchase event recorded during a session."""

    source_event_id: str
    event_time: str
    product_id: int
    price: float
    price_valid: bool
    brand: str | None
    category_id: int
    category_code: str | None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class SessionState:
    """Complete reconstructed state for one `user_session`."""

    user_session: str
    user_id: int
    user_ids: list[int]
    source_file: str
    first_event_time: str
    last_event_time: str
    last_event_epoch_ms: int
    last_source_row: int
    last_source_event_id: str
    event_count: int
    view_count: int
    cart_count: int
    remove_count: int
    purchase_count: int
    orphan_remove_count: int
    invalid_price_count: int
    viewed_products: dict[int, int]  # product_id -> latest view event_epoch_ms
    cart_items: dict[int, CartItem]
    purchases: list[PurchaseRecord]
    cart_item_count: int
    cart_distinct_products: int
    cart_value: float
    cart_value_status: str
    has_purchase: bool
    session_outcome: str
    cart_add_counts: dict[int, int]  # product_id -> count of `cart` events
    ordered_events: list[dict[str, Any]]


@dataclass
class LoadStats:
    """Audit statistics from reading a source/subset CSV file."""

    total_rows_read: int = 0
    valid_events: int = 0
    skipped_null_session: int = 0
    skipped_invalid_event_type: int = 0


@dataclass
class ImportReport:
    """Result metrics returned by Redis ingestion."""

    events_submitted: int = 0
    events_applied: int = 0
    events_skipped_idempotent: int = 0
    sessions_created_or_updated: int = 0
    out_of_order_replays: int = 0
    elapsed_seconds: float = 0.0
