"""Debezium PostgreSQL event validation; no Spark dependency.

The connector uses JSON with schemas disabled, decimal.handling.mode=string
and PostgreSQL DATE as days since 1970-01-01. Bad non-tombstone events must
fail the micro-batch rather than silently corrupt the current-state table.
"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
import json
from typing import Any

VALID_STATUSES = frozenset({"paid", "pending", "cancelled"})
EPOCH = date(1970, 1, 1)


def _positive_id(value: Any, label: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{label} must be an integer")
    try:
        converted = int(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError(f"{label} must be an integer") from error
    if converted <= 0:
        raise ValueError(f"{label} must be positive")
    return converted


def _parse_date(value: Any) -> date:
    try:
        if isinstance(value, int) and not isinstance(value, bool):
            return EPOCH + timedelta(days=value)
        if isinstance(value, str):
            return date.fromisoformat(value)
    except (OverflowError, ValueError) as error:
        raise ValueError("Invalid order_date") from error
    raise ValueError("Invalid order_date; expected epoch days or ISO date")


def parse_event(value_json: str | None, topic: str, partition: int, offset: int) -> dict[str, Any] | None:
    """Parse one Kafka event. Return None only for Kafka tombstones."""
    if value_json is None:
        return None

    try:
        root = json.loads(value_json)
    except (ValueError, TypeError) as error:
        raise ValueError(f"Malformed CDC JSON at offset {offset}") from error
    if not isinstance(root, dict):
        raise ValueError(f"Invalid CDC payload at offset {offset}")
    payload = root.get("payload", root)
    if not isinstance(payload, dict):
        raise ValueError(f"Invalid CDC envelope at offset {offset}")

    op = payload.get("op")
    if op not in ("r", "c", "u", "d"):
        raise ValueError(f"Unexpected CDC operation {op!r} at offset {offset}")
    row = payload.get("before") if op == "d" else payload.get("after")
    if not isinstance(row, dict):
        raise ValueError(f"Missing CDC row for {op} at offset {offset}")

    order_id = _positive_id(row.get("order_id"), "order_id")
    result: dict[str, Any] = {
        "topic": topic,
        "kafka_partition": int(partition),
        "kafka_offset": int(offset),
        "op": op,
        "order_id": order_id,
        "event_json": value_json,
        "customer_id": None,
        "city": None,
        "amount": None,
        "status": None,
        "order_date": None,
    }
    if op == "d":
        return result

    customer_id = _positive_id(row.get("customer_id"), "customer_id")
    city = row.get("city")
    if not isinstance(city, str) or not city.strip():
        raise ValueError(f"Invalid city at offset {offset}")
    status = row.get("status")
    if not isinstance(status, str) or status.strip().lower() not in VALID_STATUSES:
        raise ValueError(f"Invalid status at offset {offset}")
    try:
        amount = Decimal(str(row.get("amount")))
    except (InvalidOperation, TypeError, ValueError) as error:
        raise ValueError(f"Invalid amount at offset {offset}") from error
    if not amount.is_finite() or amount <= 0 or amount > Decimal("9999999999.99"):
        raise ValueError(f"Invalid amount range at offset {offset}")
    if amount.as_tuple().exponent < -2:
        raise ValueError(f"Amount has more than two decimal places at offset {offset}")

    result.update(
        customer_id=customer_id,
        city=city.strip(),
        amount=amount,
        status=status.strip().lower(),
        order_date=_parse_date(row.get("order_date")),
    )
    return result
