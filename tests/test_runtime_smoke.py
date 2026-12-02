from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.runtime_smoke import smoke_test_runtime


class RuntimeSmokeTests(unittest.TestCase):
    def test_disposable_smoke_exercises_three_utilities_and_cleans_up(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            root = Path(directory)
            summary = smoke_test_runtime(
                None, root, start=datetime(2026, 10, 1, tzinfo=timezone.utc),
                steps=8, copies=1, max_records=24,
                max_total_payload_bytes=10000, iterations=2,
            )
            self.assertEqual(summary["status"], "passed")
            self.assertEqual(summary["scope"], "offline_synthetic_pipeline_only")
            self.assertEqual(summary["fixture"]["raw_records"], 24)
            self.assertEqual({item["utility"] for item in summary["analysis"]["stream_statuses"]},
                             {"electric", "water", "gas"})
            self.assertTrue(summary["analysis"]["restart_skipped_completed_snapshot"])
            self.assertEqual(len(summary["benchmark"]["runs"]), 2)
            self.assertEqual(list(root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
