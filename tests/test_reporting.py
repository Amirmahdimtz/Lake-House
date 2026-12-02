"""Unit tests for reporting code; no Spark or Docker required."""

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import csv
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
from reporting import publish_reports, render_dashboard  # noqa: E402


class DashboardTests(unittest.TestCase):
    def test_metrics_and_rows(self) -> None:
        html = render_dashboard(
            [
                {"order_date": "2026-12-01", "city": "Tehran", "order_count": 2, "total_amount": Decimal("140.50")},
                {"order_date": "2026-12-01", "city": "Tabriz", "order_count": 1, "total_amount": Decimal("10.00")},
            ],
            datetime(2026, 12, 2, tzinfo=timezone.utc),
        )
        self.assertIn("150.50", html)
        self.assertIn("2026-12-02 00:00 UTC", html)
        self.assertIn("Tehran", html)

    def test_html_escapes_untrusted_city(self) -> None:
        html = render_dashboard([
            {"order_date": "2026-12-01", "city": '<img src=x onerror=alert(1)>',
             "order_count": 1, "total_amount": Decimal("2.00")}
        ])
        self.assertNotIn("<img", html)
        self.assertIn("&lt;img", html)

    def test_empty_report(self) -> None:
        html = render_dashboard([])
        self.assertIn("0.00", html)
        self.assertIn("هنوز فروش", html)

    def test_publish_csv_and_html(self) -> None:
        rows = [{"order_date": "2026-12-01", "city": "Tehran", "order_count": 1,
                 "total_amount": Decimal("42.50")}]
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            publish_reports(rows, output)
            self.assertTrue((output / "dashboard.html").exists())
            with (output / "daily_sales.csv").open(newline="", encoding="utf-8") as file:
                records = list(csv.DictReader(file))
            self.assertEqual(records[0]["total_amount"], "42.50")
            self.assertEqual(records[0]["city"], "Tehran")


if __name__ == "__main__":
    unittest.main()
