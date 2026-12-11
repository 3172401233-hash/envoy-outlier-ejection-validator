import io
import json
import contextlib
import tempfile
import unittest
from pathlib import Path

from envoy_outlier_ejection_validator.cli import main


class CliTests(unittest.TestCase):
    def test_demo_command(self) -> None:
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            rc = main(["demo"])
        self.assertEqual(rc, 0)
        payload = json.loads(output.getvalue())
        self.assertEqual(payload["violation_count"], 0)
        self.assertLessEqual(payload["convergence_ms"], 2_000)

    def test_pressure_and_acceptance_cli(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            directory_path = Path(directory)
            pressure_path = directory_path / "pressure.json"
            with contextlib.redirect_stdout(io.StringIO()):
                pressure_rc = main(["pressure", "--output", str(pressure_path)])
            self.assertEqual(pressure_rc, 0)
            pressure_report = json.loads(pressure_path.read_text(encoding="utf-8"))
            self.assertTrue(pressure_report["all_caps_enforced"])

            acceptance_path = directory_path / "acceptance.json"
            trace_path = directory_path / "trace.jsonl"
            with contextlib.redirect_stdout(io.StringIO()):
                acceptance_rc = main(
                    [
                        "acceptance",
                        "--quick",
                        "--output",
                        str(acceptance_path),
                        "--trace",
                        str(trace_path),
                    ]
                )
            self.assertEqual(acceptance_rc, 0)
            report = json.loads(acceptance_path.read_text(encoding="utf-8"))
            self.assertTrue(report["overall_pass"])
            self.assertTrue(trace_path.exists())
            lines = trace_path.read_text(encoding="utf-8").strip().splitlines()
            self.assertGreater(len(lines), 10)


if __name__ == "__main__":
    unittest.main()
