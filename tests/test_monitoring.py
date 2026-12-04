"""Offline unit tests for the Phase 3 local health monitor."""

from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch, MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import monitor_pipeline as monitor  # noqa: E402


class MonitoringTests(unittest.TestCase):
    def test_connector_requires_running_task(self):
        for state, expected in (("RUNNING", True), ("FAILED", False)):
            response = MagicMock()
            response.__enter__.return_value = response
            with patch.object(monitor, "urlopen", return_value=response):
                with patch.object(monitor.json, "load", return_value={
                    "connector": {"state": "RUNNING"},
                    "tasks": [{"state": state}],
                }):
                    self.assertEqual(monitor.connector_check()["ok"], expected)

    def test_spark_checks_running_service(self):
        with patch.object(monitor.subprocess, "run") as run:
            run.return_value.stdout = "spark-cdc\n"
            self.assertTrue(monitor.spark_check()["ok"])
            run.return_value.stdout = ""
            self.assertFalse(monitor.spark_check()["ok"])

    def test_report_empty_is_valid_and_age_is_optional(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "daily_sales.csv"
            path.write_text("order_date,city,order_count,total_amount\n", encoding="utf-8")
            now = path.stat().st_mtime + 3600
            self.assertTrue(monitor.report_check(path, now, None)["ok"])
            self.assertFalse(monitor.report_check(path, now, 300)["ok"])

    def test_report_metrics_and_invalid_data(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "daily_sales.csv"
            path.write_text(
                "order_date,city,order_count,total_amount\n2026-12-01,Tehran,2,70.50\n",
                encoding="utf-8",
            )
            check = monitor.report_check(path, path.stat().st_mtime, None)
            self.assertTrue(check["ok"])
            self.assertEqual(check["total_amount"], "70.50")
            self.assertEqual(check["order_count"], 2)

            path.write_text("order_date,city,order_count,total_amount\n2026-12-01,X,3,-2\n")
            self.assertFalse(monitor.report_check(path, path.stat().st_mtime, None)["ok"])

    def test_transitions_not_realerted_on_same_state(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bad = {"observed_at": "2026-12-01T10:00:00+00:00", "status": "unhealthy",
                   "checks": {"spark": {"ok": False}}}
            good = {"observed_at": "2026-12-01T10:01:00+00:00", "status": "healthy",
                    "checks": {"spark": {"ok": True}}}
            with patch.object(monitor, "OUTPUT", root):
                with patch.object(monitor, "check_all", side_effect=[bad, bad, good]):
                    monitor.run_once(None, now=1)
                    monitor.run_once(None, now=2)
                    monitor.run_once(None, now=3)
            lines = (root / "monitoring" / "alerts.jsonl").read_text().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(json.loads(lines[0])["event"], "unhealthy")
            self.assertEqual(json.loads(lines[1])["event"], "recovered")


if __name__ == "__main__":
    unittest.main()
