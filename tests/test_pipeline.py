"""Tests for the plain-Python core and the incremental local runner.

Run from the project root:
    python -m unittest discover -s tests -t . -v
"""

import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from pipeline import local_runner  # noqa: E402
from pipeline.core import (  # noqa: E402
    aggregate_daily,
    dedupe_latest,
    merge_upsert,
    split_valid,
    to_silver,
)


def bronze(order_id="o-1", amount=10, status="placed", updated="2026-12-20T10:00:00Z",
           currency="usd", batch="b1.jsonl", seq=0, **extra):
    row = {
        "order_id": order_id, "customer_id": "c-1", "amount": amount, "currency": currency,
        "status": status, "created_at": "2026-12-20T09:00:00Z", "updated_at": updated,
        "_batch_id": batch, "_seq": seq,
    }
    row.update(extra)
    return row


class ToSilverTests(unittest.TestCase):
    def test_casts_and_normalises(self):
        out = to_silver(bronze(amount="12.345", status=" Completed ", currency="eur"))
        self.assertEqual(out["amount"], round(12.345, 2))
        self.assertEqual(out["status"], "completed")
        self.assertEqual(out["currency"], "EUR")
        self.assertEqual(out["order_date"], "2026-12-20")

    def test_rejects_bad_rows_with_reason(self):
        cases = {
            "missing order_id": bronze(order_id="  "),
            "negative amount": bronze(amount=-1),
            "bad amount": bronze(amount="abc"),
            "unknown status": bronze(status="lost"),
            "bad timestamp": bronze(updated="not-a-date"),
            "unparseable json": {"_raw": "{oops", "_batch_id": "b1.jsonl", "_seq": 3},
        }
        for reason, row in cases.items():
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(ValueError, reason):
                    to_silver(row)

    def test_split_valid_separates_good_and_rejects(self):
        good, rejects = split_valid([bronze(), bronze(order_id="", seq=1)])
        self.assertEqual(len(good), 1)
        self.assertEqual(rejects[0]["reason"], "missing order_id")


class DedupeTests(unittest.TestCase):
    def test_keeps_latest_updated_at_per_order(self):
        rows = [
            to_silver(bronze(status="placed", updated="2026-12-20T10:00:00Z", seq=0)),
            to_silver(bronze(status="shipped", updated="2026-12-21T10:00:00Z", seq=1)),
        ]
        latest = dedupe_latest(rows)
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["status"], "shipped")

    def test_timezone_offsets_compare_correctly(self):
        # 12:00+02:00 is 10:00Z, which is earlier than 11:00Z even though the string is larger.
        early = to_silver(bronze(status="placed", updated="2026-12-20T12:00:00+02:00", seq=0))
        late = to_silver(bronze(status="shipped", updated="2026-12-20T11:00:00Z", seq=1))
        self.assertEqual(dedupe_latest([early, late])[0]["status"], "shipped")


class MergeTests(unittest.TestCase):
    def test_insert_then_update_then_stale_skip(self):
        target: dict[str, dict] = {}
        new = to_silver(bronze(status="placed", updated="2026-12-20T10:00:00Z"))
        self.assertEqual(merge_upsert(target, [new])["inserted"], 1)

        newer = to_silver(bronze(status="shipped", updated="2026-12-21T10:00:00Z"))
        self.assertEqual(merge_upsert(target, [newer])["updated"], 1)

        stale = to_silver(bronze(status="placed", updated="2026-12-19T10:00:00Z"))
        self.assertEqual(merge_upsert(target, [stale])["skipped"], 1)
        self.assertEqual(target["o-1"]["status"], "shipped")

    def test_replaying_same_source_is_idempotent(self):
        target: dict[str, dict] = {}
        source = [to_silver(bronze(order_id=f"o-{i}", seq=i)) for i in range(3)]
        merge_upsert(target, source)
        snapshot = json.dumps(target, sort_keys=True)
        counts = merge_upsert(target, source)
        self.assertEqual(counts["inserted"] + counts["updated"], 0)
        self.assertEqual(json.dumps(target, sort_keys=True), snapshot)


class GoldTests(unittest.TestCase):
    def test_cancelled_orders_excluded_from_revenue_but_counted(self):
        rows = [
            to_silver(bronze(order_id="a", amount=100, status="completed", seq=0)),
            to_silver(bronze(order_id="b", amount=50, status="cancelled", seq=1)),
            to_silver(bronze(order_id="c", amount=25, status="placed", seq=2)),
        ]
        agg = aggregate_daily(rows, {("2026-12-20", "USD")})["2026-12-20|USD"]
        self.assertEqual(agg["gross_revenue"], 125.0)
        self.assertEqual(agg["orders_total"], 3)
        self.assertEqual(agg["completed_orders"], 1)

    def test_only_requested_keys_are_recomputed(self):
        rows = [to_silver(bronze(currency="USD")), to_silver(bronze(currency="EUR", order_id="x"))]
        out = aggregate_daily(rows, {("2026-12-20", "EUR")})
        self.assertEqual(list(out), ["2026-12-20|EUR"])


class LocalRunnerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.landing = self.tmp / "landing"
        self.state = self.tmp / "state"
        self.landing.mkdir()
        for name in ("batch_001.jsonl", "batch_002.jsonl"):
            shutil.copy(ROOT / "data" / "landing" / name, self.landing / name)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_end_to_end_and_incremental(self):
        first = local_runner.run(self.landing, self.state)
        self.assertEqual(first["batches"], ["batch_001.jsonl", "batch_002.jsonl"])
        self.assertEqual(first["rejected"], 3)  # empty id, negative amount, bad json

        state = json.loads((self.state / "state.json").read_text(encoding="utf-8"))
        silver = state["silver"]
        self.assertEqual(silver["o-1001"]["status"], "shipped")       # updated in batch 2
        self.assertEqual(silver["o-1003"]["status"], "cancelled")     # updated in batch 2
        self.assertEqual(silver["o-1002"]["status"], "completed")     # stale update ignored
        self.assertNotIn("o-1004", silver)                            # negative amount rejected

        eur = state["gold"]["2026-12-20|EUR"]
        self.assertEqual(eur["gross_revenue"], 0.0)                   # the only EUR order is cancelled
        self.assertEqual(eur["orders_total"], 1)

        # Second run: nothing new, so nothing changes.
        second = local_runner.run(self.landing, self.state)
        self.assertEqual(second["batches"], [])
        self.assertEqual(json.loads((self.state / "state.json").read_text(encoding="utf-8")), state)

    def test_new_batch_only_processes_new_file(self):
        local_runner.run(self.landing, self.state)
        (self.landing / "batch_003.jsonl").write_text(
            json.dumps(bronze(order_id="o-9", amount=5, batch="x")) + "\n", encoding="utf-8")
        report = local_runner.run(self.landing, self.state)
        self.assertEqual(report["batches"], ["batch_003.jsonl"])


if __name__ == "__main__":
    unittest.main()
