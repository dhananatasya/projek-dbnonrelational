"""Functional test suite using real source events from data/2019-10-01_subset.csv.

Executable with either `python -m unittest -v tests/test_scenarios.py` or `pytest`.
"""

from __future__ import annotations

import random
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import AppConfig
from src.loader import load_events_from_csv
from src.reconstructor import reconstruct_session
from src.redis_store import RedisSessionStore

SUBSET_CSV = Path("data/2019-10-01_subset.csv")


class TestEcommerceRedisScenarios(unittest.TestCase):
    """Eight source-event test scenarios covering reconstruction, idempotency, ordering, and TTL."""

    source_events_by_session: dict[str, list] = {}

    @classmethod
    def setUpClass(cls) -> None:
        events, _ = load_events_from_csv(SUBSET_CSV)
        grouped: dict[str, list] = {}
        for ev in events:
            grouped.setdefault(ev.user_session, []).append(ev)
        cls.source_events_by_session = grouped

    def setUp(self) -> None:
        self.store = RedisSessionStore(AppConfig(key_prefix="test_scen:", session_ttl_seconds=120))
        self.assertTrue(self.store.ping(), "Redis server must be running on localhost:6379")
        self.store.flush_namespace()

    def tearDown(self) -> None:
        self.store.flush_namespace()

    def test_scenario_1_cart_reconstruction_and_purchase(self) -> None:
        """Scenario 1: Reconstruct views, cart add/remove balance, cart value, and purchase."""
        sid = "29ecbc09-1104-4055-ac4e-7b4b498521b0"
        evs = self.source_events_by_session[sid]
        truth = reconstruct_session(sid, evs)

        report = self.store.ingest_batch(evs)
        self.assertEqual(report.events_applied, len(evs))

        got = self.store.get_session(sid)
        self.assertIsNotNone(got)
        assert got is not None
        self.assertEqual(got["session"]["session_outcome"], "purchased")
        self.assertTrue(got["session"]["has_purchase"])
        self.assertEqual(got["session"]["cart_item_count"], truth.cart_item_count)
        self.assertEqual(got["session"]["cart_distinct_products"], truth.cart_distinct_products)
        self.assertEqual(got["session"]["cart_value"], truth.cart_value)
        self.assertEqual(got["session"]["purchase_count"], truth.purchase_count)
        self.assertEqual(len(got["purchases"]), truth.purchase_count)
        self.assertEqual({v["product_id"] for v in got["viewed_products"]}, set(truth.viewed_products.keys()))
        # Product 5703537 had 2 cart + 1 remove_from_cart -> qty 1
        self.assertEqual(got["cart_items"][5703537]["qty"], 1)

    def test_scenario_2_idempotent_duplicate_replay(self) -> None:
        """Scenario 2: Replaying identical events does not duplicate items or analytics counts."""
        sid = "29ecbc09-1104-4055-ac4e-7b4b498521b0"
        evs = self.source_events_by_session[sid]

        r1 = self.store.ingest_batch(evs)
        r2 = self.store.ingest_batch(evs)
        r3 = self.store.ingest_event(evs[0])

        self.assertEqual(r1.events_applied, len(evs))
        self.assertEqual(r2.events_applied, 0)
        self.assertEqual(r2.events_skipped_idempotent, len(evs))
        self.assertEqual(r3.events_applied, 0)
        self.assertEqual(r3.events_skipped_idempotent, 1)

        got = self.store.get_session(sid)
        assert got is not None
        self.assertEqual(got["session"]["event_count"], len(evs))
        analytics = self.store.get_analytics()
        self.assertEqual(analytics["event_summary"]["total_events"], len(evs))

    def test_scenario_3_out_of_order_event_arrival(self) -> None:
        """Scenario 3: Shuffled arrival produces identical final state via deterministic replay."""
        sid = "29ecbc09-1104-4055-ac4e-7b4b498521b0"
        evs = list(self.source_events_by_session[sid])
        truth = reconstruct_session(sid, evs)

        shuffled = list(evs)
        random.Random(99).shuffle(shuffled)
        mid = len(shuffled) // 2
        r1 = self.store.ingest_batch(shuffled[:mid])
        r2 = self.store.ingest_batch(shuffled[mid:])

        self.assertEqual(r1.events_applied + r2.events_applied, len(evs))
        self.assertGreaterEqual(r2.out_of_order_replays, 1)
        got = self.store.get_session(sid)
        assert got is not None
        self.assertEqual(got["session"]["cart_item_count"], truth.cart_item_count)
        self.assertEqual(got["session"]["cart_value"], truth.cart_value)
        self.assertEqual(got["session"]["last_source_event_id"], truth.last_source_event_id)
        self.assertEqual(
            {pid: item["qty"] for pid, item in got["cart_items"].items()},
            {pid: item.qty for pid, item in truth.cart_items.items()},
        )

    def test_scenario_4_same_timestamp_tie_breaking(self) -> None:
        """Scenario 4: Events sharing identical UTC second break ties deterministically by source_row."""
        sid = "90687202-b0a5-4d11-9f00-74c9e5a10752"
        evs = list(self.source_events_by_session[sid])
        truth = reconstruct_session(sid, evs)

        for ev in reversed(evs):
            self.store.ingest_event(ev)

        got = self.store.get_session(sid)
        self.assertIsNotNone(got)
        assert got is not None
        self.assertEqual(got["session"]["cart_item_count"], truth.cart_item_count)
        self.assertEqual(got["session"]["orphan_remove_count"], truth.orphan_remove_count)
        self.assertEqual(
            [e["source_event_id"] for e in got["events"]],
            [e["source_event_id"] for e in truth.ordered_events],
        )

    def test_scenario_5_session_without_purchase(self) -> None:
        """Scenario 5: Identify session with active cart and zero purchases (not proof of abandonment)."""
        target_sid = None
        for sid, evs in self.source_events_by_session.items():
            types = {e.event_type for e in evs}
            if "cart" in types and "purchase" not in types:
                st = reconstruct_session(sid, evs)
                if st.cart_item_count > 0 and st.cart_value > 0:
                    target_sid = sid
                    break

        self.assertIsNotNone(target_sid)
        assert target_sid is not None
        evs = self.source_events_by_session[target_sid]
        self.store.ingest_batch(evs)

        got = self.store.get_session(target_sid)
        assert got is not None
        self.assertFalse(got["session"]["has_purchase"])
        self.assertEqual(got["session"]["session_outcome"], "no_purchase_with_cart")
        self.assertGreater(got["session"]["cart_value"], 0)

        analytics = self.store.get_analytics()
        self.assertEqual(analytics["sessions_with_purchase"], 0)
        self.assertEqual(analytics["sessions_without_purchase_with_cart"], 1)

    def test_scenario_6_ttl_expiry_and_invalidation(self) -> None:
        """Scenario 6: Verify simulation TTL expiration and explicit cache invalidation."""
        short_cfg = AppConfig(key_prefix="test_ttl:", session_ttl_seconds=2)
        s = RedisSessionStore(short_cfg)
        s.flush_namespace()
        try:
            sid = "29ecbc09-1104-4055-ac4e-7b4b498521b0"
            s.ingest_batch(self.source_events_by_session[sid])

            got = s.get_session(sid)
            self.assertIsNotNone(got)
            assert got is not None
            self.assertGreater(got["ttl_remaining_seconds"], 0)
            self.assertLessEqual(got["ttl_remaining_seconds"], 2)

            time.sleep(3.1)
            self.assertIsNone(s.get_session(sid))

            s.ingest_batch(self.source_events_by_session[sid])
            self.assertIsNotNone(s.get_session(sid))
            deleted = s.invalidate_session(sid)
            self.assertGreaterEqual(deleted, 5)
            self.assertIsNone(s.get_session(sid))
        finally:
            s.flush_namespace()

    def test_scenario_7_orphan_remove_and_negative_price_guard(self) -> None:
        """Scenario 7: Orphan remove_from_cart stays non-negative and negative price is flagged."""
        sid = "dcdd60c6-1a70-442d-bfb2-0252879054ad"
        evs = self.source_events_by_session[sid]
        truth = reconstruct_session(sid, evs)

        self.store.ingest_batch(evs)
        got = self.store.get_session(sid)
        self.assertIsNotNone(got)
        assert got is not None
        self.assertEqual(got["session"]["orphan_remove_count"], truth.orphan_remove_count)
        self.assertGreaterEqual(got["session"]["orphan_remove_count"], 2)
        self.assertEqual(got["session"]["invalid_price_count"], truth.invalid_price_count)
        self.assertGreaterEqual(got["session"]["invalid_price_count"], 1)
        self.assertGreaterEqual(got["session"]["cart_value"], 0.0)

    def test_scenario_8_multi_user_id_session_grouping(self) -> None:
        """Scenario 8: Group sessions cleanly under user_id even when multiple user_ids share a session."""
        sid = "7b507fd8-cbc7-4292-87e8-812beb5a8bbd"
        evs = self.source_events_by_session[sid]
        self.store.ingest_batch(evs)

        got = self.store.get_session(sid)
        self.assertIsNotNone(got)
        assert got is not None
        self.assertEqual(set(got["session"]["user_ids"]), {555722419, 555722420})
        self.assertIn(sid, self.store.get_user_sessions(555722419))
        self.assertIn(sid, self.store.get_user_sessions(555722420))


if __name__ == "__main__":
    unittest.main(verbosity=2)
