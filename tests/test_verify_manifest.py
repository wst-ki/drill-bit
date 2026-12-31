"""Use the same fixtures for Python and (optionally) the Rust executable."""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class VerifyManifestTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.data = self.root / "移动目录"
        self.data.mkdir()
        (self.data / "a.tif").write_bytes(b"abcd")
        (self.data / "b.tif").write_bytes(b"z")
        self.sha = hashlib.sha256(b"abcd").hexdigest()

    def check(self, doc, *args, success=True, parse=True):
        plan = self.root / "verify.json"
        plan.write_text(json.dumps(doc), encoding="utf-8-sig")
        engines = [[sys.executable, str(Path(__file__).resolve().parents[1] / "scripts" / "drill.py")]]
        if os.environ.get("DRILL_RUST_BIN"):
            engines.append([str(Path(os.environ["DRILL_RUST_BIN"]).resolve())])
        reports = []
        for cmd in engines:
            proc = subprocess.run(
                [*cmd, "verify", "--list", str(plan), "--out-dir", str(self.data), *args],
                cwd=self.root, timeout=15, encoding="utf-8", capture_output=True,
                env=dict(os.environ, DRILL_CONFIG=str(self.root / "no-config"), DRILL_NO_DEFAULT_CONFIG="0",
                         PYTHONUTF8="1"),
            )
            self.assertEqual(proc.returncode, 0 if success else 1, (proc.stdout, proc.stderr))
            self.assertNotIn("Traceback", proc.stderr)
            self.assertNotIn("panicked", proc.stderr)
            if parse:
                report = json.loads(proc.stdout)
                self.assertEqual(report["ok"], success)
                reports.append(report)
        if parse:
            self.assertEqual(reports[0], reports[-1])
            return reports[0]

    def test_incomplete_or_corrupt_manifest(self):
        report = self.check({"items": [
            {"staged_path": "remote:files/a.tif", "sha256": "0" * 64, "size": 4},
            {"url": "https://example.org/b.tif", "size": 2, "sha256": self.sha},
            {"output_name": "absent.tif", "size": 2},
        ]}, success=False)
        self.assertEqual(report["failed"], 3)
        self.assertEqual([x["status"] for x in report["items"]], ["sha256-mismatch", "size-mismatch", "missing"])
        self.assertIsNone(report["items"][1]["sha256"])

    def test_size_only_and_strict_mode(self):
        items = [{"output_name": "a.tif", "size": 4, "sha256": self.sha.upper()},
                 {"output_name": "b.tif", "size": 1}]
        self.assertEqual(self.check(items)["passed"], 2)
        strict = self.check(items, "--require-sha256", success=False)
        self.assertEqual(strict["passed"], 1)
        self.assertEqual(strict["items"][1]["status"], "missing-sha256")
        unknown = self.check([{"output_name": "b.tif"}], success=False)
        self.assertEqual(unknown["items"][0]["status"], "no-expectation")

    def test_saved_pull_report_relocates_by_basename(self):
        single = {"output": "C:\\archive\\a.tif", "bytes": 4, "sha256": self.sha}
        self.assertEqual(self.check(single, "--require-sha256")["passed"], 1)
        batch = {"completed": [single], "skipped": [{"output": "/archive/b.tif", "bytes": 1}],
                 "failed": [{"error": "offline"}]}
        result = self.check(batch, success=False)
        self.assertEqual((result["passed"], result["source_failures"]), (2, 1))
        batch["failed"] = []
        self.assertEqual(self.check(batch)["checked"], 2)

    def test_partial_stage_never_passes_as_complete(self):
        doc = {"items": [{"output_name": "a.tif", "size": 4}], "incomplete_count": 2}
        result = self.check(doc, success=False)
        self.assertEqual((result["passed"], result["source_failures"]), (1, 2))
        doc["incomplete_count"] = True
        self.check(doc, success=False, parse=False)

    def test_ambiguous_names_rejected(self):
        row = {"output_name": "a.tif", "size": 4}
        case_pair = [row, {"output_name": "A.tif", "size": 4}]
        if sys.platform in ("win32", "darwin"):
            self.check(case_pair, success=False, parse=False)
        else:
            (self.data / "A.tif").write_bytes(b"ABCD")
            self.assertEqual(self.check(case_pair)["passed"], 2)
        for bad in ([row, row], [], [{"output_name": "../a.tif", "size": 4}], [{"output_name": "b.tif", "sha256": ""}]):
            self.check(bad, success=False, parse=False)


if __name__ == "__main__":
    unittest.main()
