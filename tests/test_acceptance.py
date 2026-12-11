import json
import tempfile
import unittest
from pathlib import Path

from vpa_validator.acceptance import run_acceptance
from vpa_validator.cli import main


class AcceptanceReportTest(unittest.TestCase):
    def test_full_deterministic_acceptance_passes(self) -> None:
        report = run_acceptance(seed=20261212)
        self.assertTrue(report["success"], json.dumps(report["checks"], indent=2))

        for name, check in report["checks"].items():
            self.assertTrue(check["pass"], f"{name}: {check}")

        chaos = report["chaos"]
        self.assertIsNotNone(chaos["convergence_ms"])
        self.assertLessEqual(chaos["convergence_ms"], 5_000)
        self.assertLessEqual(chaos["slo"]["capacity"]["capacity_drop_ratio"], 0.10)
        self.assertGreaterEqual(
            chaos["slo"]["scheduling_model"]["throughput_ratio"], 0.80
        )
        self.assertLessEqual(chaos["slo"]["scheduling_model"]["p99_ratio"], 1.15)
        self.assertEqual(len(chaos["invariants"]["violations"]), 0)

        for name, budget in chaos["memory"].items():
            if isinstance(budget, dict) and "within_budget" in budget:
                self.assertTrue(budget["within_budget"], name)

        self.assertTrue(report["legacy"]["reproduced"])
        self.assertGreaterEqual(report["legacy"]["partial_resize_events"], 1)
        self.assertGreaterEqual(report["legacy"]["oscillation_commits"], 6)
        self.assertTrue(report["soak"]["success"])
        self.assertTrue(report["soak"]["converged"])

    def test_cli_writes_json_and_trace(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            report_path = Path(temporary) / "acceptance.json"
            trace_path = Path(temporary) / "trace.jsonl"
            exit_code = main(
                [
                    "acceptance",
                    "--seed",
                    "123",
                    "--json",
                    str(report_path),
                    "--trace",
                    str(trace_path),
                ]
            )
            self.assertEqual(exit_code, 0)
            self.assertTrue(report_path.exists())
            self.assertTrue(trace_path.exists())
            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(report["success"])
            trace_lines = trace_path.read_text(encoding="utf-8").strip().splitlines()
            self.assertGreater(len(trace_lines), 10)
            for line in trace_lines:
                json.loads(line)


if __name__ == "__main__":
    unittest.main()
