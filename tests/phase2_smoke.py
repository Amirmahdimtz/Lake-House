"""Smoke assertion for a running local Phase 2 stack (not a unit test)."""

from __future__ import annotations

import argparse
import csv
from decimal import Decimal
from pathlib import Path
import time

REPORT = Path(__file__).resolve().parents[1] / "output" / "daily_sales.csv"


def report_totals() -> tuple[Decimal, int] | None:
    try:
        with REPORT.open(newline="", encoding="utf-8") as file:
            rows = list(csv.DictReader(file))
    except (OSError, ValueError):
        return None
    if not rows:
        return None
    try:
        return (
            sum((Decimal(row["total_amount"]) for row in rows), Decimal("0")),
            sum(int(row["order_count"]) for row in rows),
        )
    except (ValueError, KeyError, ArithmeticError):
        return None


def report_diagnostics() -> str:
    """Describe only the demo report, without reading credentials or unrelated files."""
    try:
        if not REPORT.is_file():
            return f"missing at {REPORT}"
        size = REPORT.stat().st_size
        with REPORT.open(encoding="utf-8") as stream:
            preview = stream.read(400)
        return f"path={REPORT}, size={size}, preview={preview!r}"
    except OSError as error:
        return f"unreadable ({type(error).__name__})"


def wait_for_totals(amount: Decimal, count: int, max_wait: int) -> None:
    deadline = time.monotonic() + max_wait
    last = None
    while time.monotonic() < deadline:
        last = report_totals()
        if last == (amount, count):
            print(f"Sales dashboard validated: amount={amount}, count={count}")
            return
        time.sleep(3)
    raise RuntimeError(
        f"Expected amount={amount}, count={count}; last report={last}; {report_diagnostics()}"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("amount", type=Decimal)
    parser.add_argument("count", type=int)
    parser.add_argument("--max-wait", type=int, default=360)
    args = parser.parse_args()
    wait_for_totals(args.amount, args.count, args.max_wait)
