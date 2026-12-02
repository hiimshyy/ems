from datetime import datetime, timezone
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.batch_job import replay_ledger
from ems_ai.benchmark import benchmark_ledger
from ems_ai.cli import main
from ems_ai.config import load_engine_config
from ems_ai.storage import SQLiteLedger
from ems_ai.synthetic_load import generate_synthetic_load


TEMPLATE = Path(__file__).resolve().parents[1] / "examples" / "synthetic-config.json"
START = datetime(2026, 10, 1, tzinfo=timezone.utc)


class SyntheticLoadTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.db = self.root / "synthetic.sqlite"
        self.config_path = self.root / "synthetic-config.json"

    def _generate(self, **kwargs):
        return generate_synthetic_load(
            kwargs.get("template", TEMPLATE), self.db, self.config_path,
            start=kwargs.get("start", START), steps=kwargs.get("steps", 8),
            copies=kwargs.get("copies", 2), max_records=kwargs.get("max_records", 100),
            max_total_payload_bytes=kwargs.get("max_total_payload_bytes", 100000),
        )

    def test_fixture_replays_all_three_utilities_and_can_be_benchmarked(self):
        summary = self._generate()
        self.assertEqual((summary.records, summary.streams, summary.steps), (48, 6, 8))
        self.assertTrue(summary.synthetic)
        config = load_engine_config(self.config_path)
        self.assertIsNone(config.allowed_lateness)
        ledger = SQLiteLedger(self.db)
        self.assertEqual(ledger.raw_count(), 48)
        replay = replay_ledger(ledger, config, max_records=48, max_total_payload_bytes=100000)
        self.assertEqual(replay.analyzed.raw_count, 48)
        self.assertEqual(len(replay.analyzed.rejected), 0)
        self.assertEqual(len(replay.analyzed.streams), 6)
        self.assertEqual({item.stream.utility.value for item in replay.analyzed.streams},
                         {"electric", "water", "gas"})
        measured = benchmark_ledger(ledger, config, max_records=48,
                                    max_total_payload_bytes=100000, iterations=1)
        self.assertEqual(measured["snapshot"]["raw_records"], 48)
        self.assertEqual(measured["runs"][0]["decoded_measurements"], 48)
        self.assertEqual(len(list(ledger.iter_documents("results"))), 0)

    def test_caps_reject_before_creating_outputs(self):
        with self.assertRaisesRegex(ValueError, "max_records"):
            self._generate(max_records=47)
        self.assertFalse(self.db.exists())
        self.assertFalse(self.config_path.exists())
        with self.assertRaisesRegex(ValueError, "max_total_payload_bytes"):
            self._generate(max_total_payload_bytes=1)
        self.assertFalse(self.db.exists())

    def test_rejects_template_that_could_impersonate_real_source(self):
        document = json.loads(TEMPLATE.read_text(encoding="utf-8"))
        document["streams"][0]["source_id"] = "real-gateway"
        unsafe = self.root / "unsafe.json"
        unsafe.write_text(json.dumps(document), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "synthetic- source IDs"):
            self._generate(template=unsafe)
        self.assertFalse(self.db.exists())

    def test_cli_generates_bounded_fixture(self):
        output = StringIO()
        with redirect_stdout(output):
            status = main([
                "generate-synthetic", "--template", str(TEMPLATE),
                "--db", str(self.db), "--config-out", str(self.config_path),
                "--start", "2026-10-01T00:00:00Z", "--steps", "4", "--copies", "1",
                "--max-records", "12", "--max-total-payload-bytes", "10000",
            ])
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(output.getvalue())["records"], 12)
        self.assertEqual(SQLiteLedger(self.db).raw_count(), 12)


if __name__ == "__main__":
    unittest.main()
