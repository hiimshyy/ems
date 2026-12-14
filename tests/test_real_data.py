"""EMS_DATA_DIR resolution and the read-only promise for real data tests."""

from hashlib import sha256
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import real_data  # noqa: E402
from ems_ai.tramtong_anomaly import analyze_metric, read_all  # noqa: E402


class RealDataLocationTests(unittest.TestCase):
    def test_env_var_overrides_repo_data_folder(self):
        self.assertEqual(real_data.data_dir({}), real_data.REPO_DATA)
        self.assertEqual(real_data.data_dir({"EMS_DATA_DIR": "  "}), real_data.REPO_DATA)
        self.assertEqual(real_data.data_dir({"EMS_DATA_DIR": "/somewhere"}), Path("/somewhere"))
        self.assertEqual(real_data.real_data_path("x.csv", {"EMS_DATA_DIR": "/d"}),
                         Path("/d") / "x.csv")

    def test_only_bare_file_names_are_accepted(self):
        for name in ("", "../x.csv", "a/b.csv"):
            with self.assertRaises(ValueError):
                real_data.real_data_path(name, {})

    def test_skip_reason_names_the_variable(self):
        self.assertIn("EMS_DATA_DIR", real_data.skip_reason(Path("x.csv")))


class RealDataIsOnlyReadTests(unittest.TestCase):
    NAME = "tram-tong-20261028-29-overnight-trust.csv"
    PATH = real_data.real_data_path(NAME)

    @unittest.skipUnless(PATH.exists(), real_data.skip_reason(PATH))
    def test_scoring_real_csv_leaves_it_byte_identical(self):
        before = sha256(self.PATH.read_bytes()).hexdigest()
        series, _ = read_all(str(self.PATH), ["average_current_a"], max_rows=100_000)
        analyze_metric(series["average_current_a"], "average_current_a")
        self.assertEqual(sha256(self.PATH.read_bytes()).hexdigest(), before)


if __name__ == "__main__":
    unittest.main()
