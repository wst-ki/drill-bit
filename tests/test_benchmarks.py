from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
BENCH_DIR = REPO_ROOT / "benchmarks"


class BenchmarksSuiteTests(unittest.TestCase):
    def test_profile_example_is_valid_and_sanitized(self):
        profile = json.loads((BENCH_DIR / "profile.example.json").read_text(encoding="utf-8"))
        self.assertIn("cf_worker", profile)
        self.assertIn("openlist", profile)
        self.assertIn("onedrive", profile)
        self.assertEqual(profile["cf_worker"]["worker_url"], "https://your-worker.example.com")

    def test_all_benchmark_scripts_help_exit_zero(self):
        for name in (
            "ablation_engine.py",
            "ablation_cf_relay.py",
            "ablation_onedrive.py",
            "ablation_colab.py",
            "ablation_datacenter.py",
            "summarize.py",
        ):
            proc = subprocess.run(
                [sys.executable, str(BENCH_DIR / name), "--help"],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, f"{name} --help failed: {proc.stderr}")

    def test_colab_and_onedrive_mock_and_summarize_sanitize(self):
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            colab_json = td / "colab.json"
            od_json = td / "onedrive.json"
            summary_md = td / "summary.md"

            p_colab = subprocess.run(
                [
                    sys.executable,
                    str(BENCH_DIR / "ablation_colab.py"),
                    "--mode",
                    "mock",
                    "--file-count",
                    "4",
                    "--mock-latency-ms",
                    "5",
                    "--output",
                    str(colab_json),
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(p_colab.returncode, 0, p_colab.stderr)
            colab_data = json.loads(colab_json.read_text(encoding="utf-8"))
            self.assertTrue(colab_data["all_ok"])

            p_od = subprocess.run(
                [
                    sys.executable,
                    str(BENCH_DIR / "ablation_onedrive.py"),
                    "--mock",
                    "--file-count",
                    "4",
                    "--mock-latency-ms",
                    "5",
                    "--runners",
                    "python-stdlib",
                    "--output",
                    str(od_json),
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(p_od.returncode, 0, p_od.stderr)
            od_data = json.loads(od_json.read_text(encoding="utf-8"))
            self.assertTrue(od_data["all_ok"])

            # Inject a synthetic sensitive term and verify summarize --sanitize redacts it.
            od_data["host_label"] = "secret-host.example"
            od_json.write_text(json.dumps(od_data), encoding="utf-8")

            p_sum = subprocess.run(
                [
                    sys.executable,
                    str(BENCH_DIR / "summarize.py"),
                    "--input-dir",
                    str(td),
                    "--output",
                    str(summary_md),
                    "--sanitize",
                    "--redact",
                    "secret-host.example",
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(p_sum.returncode, 0, p_sum.stderr)
            md = summary_md.read_text(encoding="utf-8")
            self.assertIn("drill-bit Ablation Summary", md)
            self.assertNotIn("secret-host.example", md)


if __name__ == "__main__":
    unittest.main()
