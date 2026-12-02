"""Offline target-device evidence capture without requiring Jetson hardware."""

from contextlib import redirect_stdout
from datetime import datetime, timezone
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.cli import main
from ems_ai.device_validation import run_device_validation


class DeviceValidationTests(unittest.TestCase):
    def test_success_saves_environment_and_three_utility_smoke(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            parent = Path(directory) / "runs"
            result = run_device_validation(
                parent, None,
                start=datetime(2026, 10, 1, tzinfo=timezone.utc),
                steps=20, copies=1, max_records=100,
                max_total_payload_bytes=1048576, iterations=1,
            )
            self.assertEqual(result.status, "passed")
            self.assertEqual(result.directory.parent, parent.resolve())
            environment = json.loads((result.directory / "environment.json").read_text(
                encoding="utf-8"))
            smoke = json.loads((result.directory / "smoke.json").read_text(
                encoding="utf-8"))
            self.assertEqual(environment["scope"], "offline_synthetic_pipeline_only")
            self.assertTrue(environment["platform"]["python"])
            self.assertEqual(smoke["status"], "passed")
            self.assertEqual({item["utility"] for item in smoke["analysis"]["stream_statuses"]},
                             {"electric", "water", "gas"})
            self.assertFalse((result.directory / "error.json").exists())

    def test_cli_failure_keeps_diagnostics_and_returns_nonzero(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            output = StringIO()
            with patch("ems_ai.device_validation.smoke_test_runtime",
                       side_effect=RuntimeError("synthetic check failed")):
                with redirect_stdout(output):
                    status = main([
                        "validate-device", "--output-parent", str(Path(directory) / "runs"),
                        "--start", "2026-10-01T00:00:00Z", "--steps", "20",
                        "--copies", "1", "--max-records", "100",
                        "--max-total-payload-bytes", "1048576", "--iterations", "1",
                    ])
            self.assertEqual(status, 1)
            summary = json.loads(output.getvalue())
            saved = Path(summary["directory"])
            self.assertEqual(summary["status"], "failed")
            self.assertTrue((saved / "environment.json").is_file())
            self.assertEqual(json.loads((saved / "error.json").read_text(
                encoding="utf-8"))["error_type"], "RuntimeError")
            self.assertFalse((saved / "smoke.json").exists())


if __name__ == "__main__":
    unittest.main()
