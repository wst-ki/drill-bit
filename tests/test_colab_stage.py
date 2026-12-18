from __future__ import annotations

import importlib.util
import json
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.check_public_hygiene import scan_text

REPO_ROOT = Path(__file__).resolve().parents[1]
STAGE_SCRIPT = REPO_ROOT / "relays" / "colab-rclone" / "drill_stage.py"
STAGE_NOTEBOOK = REPO_ROOT / "relays" / "colab-rclone" / "drill_stage.ipynb"


def _load_stage_module():
    spec = importlib.util.spec_from_file_location("drill_stage", STAGE_SCRIPT)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    import sys
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class ColabStageTests(unittest.TestCase):
    def test_notebook_is_valid_and_clean(self):
        self.assertTrue(STAGE_NOTEBOOK.is_file())
        raw = STAGE_NOTEBOOK.read_text(encoding="utf-8")
        nb = json.loads(raw)
        self.assertEqual(nb.get("nbformat"), 4)
        cells = nb.get("cells") or []
        self.assertGreaterEqual(len(cells), 5)
        for cell in cells:
            self.assertTrue(cell.get("source"))
            if cell.get("cell_type") == "code":
                self.assertEqual(cell.get("outputs", []), [])
        self.assertEqual(scan_text(raw, context="drill_stage.ipynb"), [])

    def test_skip_existing_and_continue_on_error_and_manifest_input(self):
        mod = _load_stage_module()
        remote_files: dict[str, bytes] = {}
        downloaded: list[str] = []

        def fake_run(cmd, input=None, check=False, capture_output=False, text=False):
            if cmd[0] == "curl":
                if input is not None:
                    url_line = next(l for l in input.splitlines() if l.startswith("url = "))
                    out_line = next(l for l in input.splitlines() if l.startswith("output = "))
                    url = json.loads(url_line.split(" = ", 1)[1])
                    out_path = Path(json.loads(out_line.split(" = ", 1)[1]))
                    downloaded.append(url)
                    if "fail.tif" in url:
                        return subprocess.CompletedProcess(cmd, 22, "", "")
                    out_path.write_bytes(f"DATA:{url}".encode("utf-8"))
                    return subprocess.CompletedProcess(cmd, 0, "", "")
                url = cmd[-1]
                out_idx = cmd.index("-o") + 1
                out_path = Path(cmd[out_idx])
                downloaded.append(url)
                if "fail.tif" in url:
                    return subprocess.CompletedProcess(cmd, 22, "", "")
                out_path.write_bytes(f"DATA:{url}".encode("utf-8"))
                return subprocess.CompletedProcess(cmd, 0, "", "")
            if Path(cmd[0]).name == "rclone" and cmd[1] == "copyto":
                src, dst = cmd[2], cmd[3]
                if src.startswith("onedrive:"):
                    if src in remote_files:
                        Path(dst).write_bytes(remote_files[src])
                        return subprocess.CompletedProcess(cmd, 0, "", "")
                    return subprocess.CompletedProcess(cmd, 1, "", "not found")
                remote_files[dst] = Path(src).read_bytes()
                return subprocess.CompletedProcess(cmd, 0, "", "")
            if Path(cmd[0]).name == "rclone" and cmd[1] == "lsjson":
                target = cmd[3]
                if target in remote_files:
                    body = json.dumps({"Size": len(remote_files[target]), "IsDir": False})
                    return subprocess.CompletedProcess(cmd, 0, body, "")
                return subprocess.CompletedProcess(cmd, 3, "", "not found")
            raise AssertionError(f"unexpected cmd: {cmd}")

        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            manifest_in = td / "plan.json"
            manifest_in.write_text(
                json.dumps(
                    {
                        "items": [
                            {"url": "https://example.org/a.tif", "output_name": "a.tif"},
                            {"url": "https://example.org/fail.tif", "output_name": "fail.tif"},
                        ]
                    }
                ),
                encoding="utf-8",
            )
            bearer = td / "upstream.tok"
            bearer.write_text("tok-hidden\n", encoding="utf-8")
            manifest_out = td / "staged_manifest.json"
            failed_out = td / "failed_stage.json"

            with patch.object(mod.shutil, "which", return_value="/usr/bin/rclone"), patch.object(
                mod.subprocess, "run", side_effect=fake_run
            ):
                rc1 = mod.main(
                    [
                        "--urls-file",
                        str(manifest_in),
                        "--remote",
                        "onedrive:staging",
                        "--bearer-file",
                        str(bearer),
                        "--manifest-out",
                        str(manifest_out),
                        "--failed-out",
                        str(failed_out),
                        "--continue-on-error",
                        "--sync-remote-manifest",
                    ]
                )
                self.assertEqual(rc1, 1)
                self.assertTrue(failed_out.is_file())
                failed_text = failed_out.read_text(encoding="utf-8")
                self.assertNotIn("tok-hidden", failed_text)
                failed_doc = json.loads(failed_text)
                self.assertEqual(failed_doc["items"][0]["output_name"], "fail.tif")
                self.assertIn("onedrive:staging/a.tif", remote_files)

                # Re-run with --skip-existing on a.tif only -> should NOT re-download a.tif
                downloaded.clear()
                manifest_ok = td / "only_a.txt"
                manifest_ok.write_text("https://example.org/a.tif\n", encoding="utf-8")
                rc2 = mod.main(
                    [
                        "--urls-file",
                        str(manifest_ok),
                        "--remote",
                        "onedrive:staging",
                        "--manifest-out",
                        str(manifest_out),
                        "--skip-existing",
                    ]
                )
                self.assertEqual(rc2, 0)
                self.assertEqual(downloaded, [])

    def test_pack_tar_creates_single_archive(self):
        mod = _load_stage_module()
        uploaded: dict[str, bytes] = {}

        def fake_run(cmd, check=False, capture_output=False, text=False):
            if cmd[0] == "curl":
                url = cmd[-1]
                out_path = Path(cmd[cmd.index("-o") + 1])
                out_path.write_bytes(f"BODY:{url}".encode("utf-8"))
                return subprocess.CompletedProcess(cmd, 0, "", "")
            if Path(cmd[0]).name == "rclone" and cmd[1] == "copyto":
                uploaded[cmd[3]] = Path(cmd[2]).read_bytes()
                return subprocess.CompletedProcess(cmd, 0, "", "")
            raise AssertionError(f"unexpected cmd: {cmd}")

        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            urls = td / "urls.txt"
            urls.write_text("https://example.org/f1.bin\nhttps://example.org/f2.bin\n", encoding="utf-8")
            manifest_out = td / "staged_manifest.json"

            with patch.object(mod.shutil, "which", return_value="/usr/bin/rclone"), patch.object(
                mod.subprocess, "run", side_effect=fake_run
            ):
                rc = mod.main(
                    [
                        "--urls-file",
                        str(urls),
                        "--remote",
                        "onedrive:staging",
                        "--manifest-out",
                        str(manifest_out),
                        "--pack-tar",
                        "batch_001.tar",
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertIn("onedrive:staging/batch_001.tar", uploaded)
            doc = json.loads(manifest_out.read_text(encoding="utf-8"))
            self.assertEqual(len(doc["items"]), 1)
            self.assertEqual(doc["items"][0]["output_name"], "batch_001.tar")
            self.assertEqual(len(doc["items"][0]["members"]), 2)

            tar_copy = td / "verify.tar"
            tar_copy.write_bytes(uploaded["onedrive:staging/batch_001.tar"])
            with tarfile.open(tar_copy, "r") as tf:
                self.assertEqual(sorted(tf.getnames()), ["f1.bin", "f2.bin"])


if __name__ == "__main__":
    unittest.main()
