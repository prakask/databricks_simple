"""Core pipeline logic in plain Python (stdlib only).

These functions hold the business rules: validation, deduplication, MERGE
semantics and gold aggregation. The Databricks job in databricks/ implements the
same rules in Spark SQL (see sql/), and tests/ exercises this module locally.
"""

from __future__ import annotations

from datetime import datetime, timezone

VALID_STATUSES = frozenset({"placed", "shipped", "completed", "cancelled"})


def parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (accepts 'Z') and normalise to UTC."""
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def to_silver(raw: dict) -> dict:
    """Clean and type one bronze record. Raises ValueError with a reason if invalid."""
    if "_raw" in raw:
        raise ValueError("unparseable json")

    order_id = str(raw.get("order_id") or "").strip()
    if not order_id:
        raise ValueError("missing order_id")

    try:
        amount = round(float(raw["amount"]), 2)
    except (KeyError, TypeError, ValueError):
        raise ValueError("bad amount")
    if amount < 0:
        raise ValueError("negative amount")

    status = str(raw.get("status") or "").strip().lower()
    if status not in VALID_STATUSES:
        raise ValueError(f"unknown status {status!r}")

    try:
        created_at = parse_ts(raw["created_at"])
        updated_at = parse_ts(raw["updated_at"])
    except (KeyError, TypeError, ValueError):
        raise ValueError("bad timestamp")

    return {
        "order_id": order_id,
        "customer_id": str(raw.get("customer_id") or "").strip(),
        "amount": amount,
        "currency": str(raw.get("currency") or "USD").strip().upper(),
        "status": status,
        "order_date": created_at.date().isoformat(),
        "created_at": created_at.isoformat(),
        "updated_at": updated_at.isoformat(),
        "_batch_id": raw["_batch_id"],
        "_seq": raw["_seq"],
    }


def split_valid(bronze_rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Return (valid silver rows, rejects). Rejects keep the raw record and reason."""
    good, rejects = [], []
    for raw in bronze_rows:
        try:
            good.append(to_silver(raw))
        except ValueError as exc:
            rejects.append({"record": raw, "reason": str(exc)})
    return good, rejects


def dedupe_latest(rows: list[dict]) -> list[dict]:
    """Keep one row per order_id: the latest updated_at, then latest batch and seq."""
    best: dict[str, dict] = {}
    for row in rows:
        key = (parse_ts(row["updated_at"]), row["_batch_id"], row["_seq"])
        current = best.get(row["order_id"])
        if current is None or key > current["_rank"]:
            best[row["order_id"]] = {**row, "_rank": key}
    return [{k: v for k, v in r.items() if k != "_rank"} for r in best.values()]


def merge_upsert(target: dict[str, dict], source: list[dict]) -> dict[str, int]:
    """In-memory equivalent of Delta MERGE INTO:

        WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE
        WHEN NOT MATCHED THEN INSERT

    Re-running the same source is a no-op, so loads are idempotent.
    """
    counts = {"inserted": 0, "updated": 0, "skipped": 0}
    for row in source:
        existing = target.get(row["order_id"])
        if existing is None:
            target[row["order_id"]] = row
            counts["inserted"] += 1
        elif parse_ts(row["updated_at"]) > parse_ts(existing["updated_at"]):
            target[row["order_id"]] = row
            counts["updated"] += 1
        else:
            counts["skipped"] += 1
    return counts


def aggregate_daily(silver_rows: list[dict], keys: set[tuple[str, str]]) -> dict[str, dict]:
    """Gold: revenue per (order_date, currency) for the given keys only.

    Recomputing whole affected keys (instead of adding deltas) keeps gold correct
    even when a batch is replayed.
    """
    buckets: dict[str, dict] = {}
    for row in silver_rows:
        key = (row["order_date"], row["currency"])
        if key not in keys:
            continue
        gold_key = f"{key[0]}|{key[1]}"
        agg = buckets.setdefault(gold_key, {
            "order_date": key[0],
            "currency": key[1],
            "gross_revenue": 0.0,
            "orders_total": 0,
            "completed_orders": 0,
        })
        agg["orders_total"] += 1
        if row["status"] != "cancelled":
            agg["gross_revenue"] = round(agg["gross_revenue"] + row["amount"], 2)
        if row["status"] == "completed":
            agg["completed_orders"] += 1
    return buckets
