from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from scripts.check_public_hygiene import scan_text

REPO_ROOT = Path(__file__).resolve().parents[1]
STAGE_SCRIPT = REPO_ROOT / "relays" / "colab-rclone" / "drill_stage.py"
STAGE_NOTEBOOK = REPO_ROOT / "relays" / "colab-rclone" / "drill_stage.ipynb"


def _load_stage_module():
    spec = importlib.util.spec_from_file_location("drill_stage", STAGE_SCRIPT)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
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
                compile("".join(cell["source"]), STAGE_NOTEBOOK.name, "exec")
        self.assertEqual(scan_text(raw, context="drill_stage.ipynb"), [])

    def test_notebook_does_not_export_restored_or_stale_manifest(self):
        cells = json.loads(STAGE_NOTEBOOK.read_text(encoding="utf-8"))["cells"]
        run, export = ("".join(cell["source"]) for cell in cells[-2:])
        ns = {"INPUT_PATH": "stage_plan.json", "BEARER_FILE": None, "conf_path": "rclone.conf"}
        colab = Mock()
        with tempfile.TemporaryDirectory() as tmp, patch.dict(sys.modules, {"google.colab": colab}), \
                patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 1)) as command, \
                patch("builtins.print") as output:
            cwd = os.getcwd()
            try:
                os.chdir(tmp)
                exec(run, ns)
                doc = {"items": [{"output_name": "ok"}], "incomplete_count": 1, "run_id": "a" * 32}
                manifest = Path("staged_manifest.json")
                manifest.write_text(json.dumps(doc))
                with self.assertRaisesRegex(RuntimeError, "先前"):
                    exec(export, ns)
                colab.files.download.assert_not_called()
                doc["run_id"] = command.call_args.kwargs["env"]["DRILL_STAGE_RUN_ID"]
                manifest.write_text(json.dumps(doc))
                exec(export, ns)
                colab.files.download.assert_called_once_with(manifest.name)
                self.assertIn("--continue-on-error", str(output.call_args_list))
                self.assertNotIn("rclone copyto", str(output.call_args_list))
            finally:
                os.chdir(cwd)

    def test_notebook_credentials_stay_in_private_files(self):
        cells = json.loads(STAGE_NOTEBOOK.read_text(encoding="utf-8"))["cells"]
        configure = "".join(cells[2]["source"]).replace(
            'AUTH_METHOD = "upload_rclone_conf"', 'AUTH_METHOD = "paste_onedrive_token"')
        inputs = "".join(cells[3]["source"]).replace(
            'INPUT_MODE = "upload_file"', 'INPUT_MODE = "paste_urls"').replace(
            'USE_UPSTREAM_BEARER = False', 'USE_UPSTREAM_BEARER = True')
        ns = {}
        values = [json.dumps({"access_token": "fixture-oauth"}), "fixture-upstream"]
        with patch("getpass.getpass", side_effect=values), patch("builtins.print") as output, \
                patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            exec(configure, ns)
            self.addCleanup(ns["auth_area"].cleanup)
            exec(inputs, ns)
            for path, marker in ((ns["conf_path"], "fixture-oauth"), (ns["BEARER_FILE"], "fixture-upstream")):
                self.assertIn(marker, path.read_text())
                if os.name == "posix":
                    self.assertEqual(path.stat().st_mode & 0o077, 0)
                self.assertNotIn(marker, str([call.args for call in run.call_args_list]))
                self.assertNotIn(marker, str(output.call_args_list))
            for call in run.call_args_list:
                self.assertEqual(call.kwargs["env"]["RCLONE_CONFIG"], str(ns["conf_path"]))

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
                    return subprocess.CompletedProcess(cmd, 4, "", "not found")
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

        def fake_run(cmd, input=None, check=False, capture_output=False, text=False):
            if cmd[0] == "curl":
                cfg = dict(line.split(" = ", 1) for line in input.splitlines() if " = " in line)
                url = json.loads(cfg["url"])
                out_path = Path(json.loads(cfg["output"]))
                self.assertNotIn(url, cmd)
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

            kwargs = dict(
                work_dir=td, header_args=[], skip_existing=True,
                existing_items=mod._load_existing_manifest_items(manifest_out, "onedrive:staging"),
            )
            archive = doc["items"][0]
            with patch.object(mod, "_rclone_stat", return_value=(archive["size"], archive["sha256"])), \
                    patch.object(mod, "_curl_download") as download:
                tasks = mod.load_stage_inputs(urls)
                skipped, errors = mod.stage_pack_tar(tasks, "batch_001", "onedrive:staging", **kwargs)
                self.assertFalse(errors)
                self.assertEqual(skipped["verified"], "remote-sha256")
                self.assertEqual(skipped["members"], archive["members"])
                with self.assertRaisesRegex(RuntimeError, "inputs changed"):
                    mod.stage_pack_tar(list(reversed(tasks)), "batch_001", "onedrive:staging", **kwargs)
                download.assert_not_called()

    def test_sync_failure_preserves_success_and_stops_submitting(self):
        mod = _load_stage_module()
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(mod.shutil, "which", return_value="/usr/bin/rclone"), \
                patch.object(mod, "_try_pull_existing_manifest"), \
                patch.object(mod, "_rclone_upload", side_effect=RuntimeError("remote error")) as upload, \
                patch.object(mod, "stage_one") as stage:
            td = Path(tmp)
            urls, out = td / "plan.txt", td / "manifest.json"
            urls.write_text("https://example.org/a\nhttps://example.org/b\n")
            stage.return_value = {"source_url": "https://example.org/a", "output_name": "a",
                                  "staged_path": "drive:stash/a", "size": 20, "sha256": "a" * 64}
            rc = mod.main(["--urls-file", str(urls), "--remote", "drive:stash", "--manifest-out", str(out),
                           "--sync-remote-manifest", "--continue-on-error"])
            self.assertEqual(rc, 1)
            stage.assert_called_once()
            upload.assert_called_once()
            self.assertEqual(json.loads(out.read_bytes())["items"], [stage.return_value])
            self.assertFalse((td / "failed_stage.json").exists())

    def test_invalid_or_unreadable_remote_checkpoint_is_not_replaced(self):
        mod = _load_stage_module()
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(mod.shutil, "which", return_value="/usr/bin/rclone"), \
                patch.object(mod.subprocess, "run", return_value=subprocess.CompletedProcess([], 5)) as proc, \
                patch.object(mod, "stage_one") as stage:
            td = Path(tmp)
            src, out = td / "plan.txt", td / "staged.json"
            src.write_text("https://example.org/a\n")
            args = ["--urls-file", str(src), "--remote", "drive:stash", "--manifest-out", str(out),
                    "--skip-existing", "--sync-remote-manifest"]
            self.assertEqual(mod.main(args), 1)
            self.assertFalse(out.exists())
            out.write_text("{broken")
            self.assertEqual(mod.main(args), 1)
            self.assertEqual(out.read_text(), "{broken")
            stage.assert_not_called()
            proc.assert_called_once()

    def test_retry_failed_subset_restores_original_manifest_in_order(self):
        mod = _load_stage_module()
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(mod.shutil, "which", return_value="/usr/bin/rclone"), \
                patch.object(mod, "_try_pull_existing_manifest"), \
                patch.object(mod, "_rclone_stat", return_value=(1, None)) as stat, \
                patch.object(mod, "_rclone_upload") as upload, patch.object(mod, "_curl_download") as download:
            td = Path(tmp)
            src, out = td / "plan.txt", td / "staged.json"
            src.write_text("https://example.org/a\nhttps://example.org/b\nhttps://example.org/c\n")
            def do_download(url, file, headers):
                if url.endswith("/b"):
                    raise RuntimeError("offline")
                file.write_bytes(b"a")
            download.side_effect = do_download
            args = ["--remote", "drive:stash", "--manifest-out", str(out), "--sync-remote-manifest",
                    "--continue-on-error"]
            self.assertEqual(mod.main([*args, "--urls-file", str(src)]), 1)
            partial = json.loads(out.read_bytes())
            self.assertEqual([it["output_name"] for it in partial["items"]], ["a", "c"])
            self.assertEqual(partial["incomplete_count"], 1)
            with self.assertRaisesRegex(ValueError, "Incomplete manifest"):
                mod.load_stage_inputs(out)
            download.reset_mock()
            download.side_effect = lambda url, file, headers: file.write_bytes(b"b")
            retry = td / "failed_stage.json"
            malformed = td / "malformed.json"
            bad = json.loads(retry.read_bytes())
            bad["retry_from"]["positions"] = [0]
            malformed.write_text(json.dumps(bad))
            self.assertEqual(mod.main([*args, "--urls-file", str(malformed)]), 1)
            self.assertEqual(json.loads(out.read_bytes()), partial)
            download.assert_not_called()
            self.assertEqual(mod.main([*args, "--urls-file", str(retry)]), 0)
            final = json.loads(out.read_bytes())
            self.assertEqual([it["output_name"] for it in final["items"]], ["a", "b", "c"])
            self.assertEqual(final["incomplete_count"], 0)
            download.assert_called_once()
            self.assertEqual(download.call_args.args[0], "https://example.org/b")
            self.assertEqual(stat.call_count, 2)
            self.assertEqual(upload.call_args.args[1], "drive:stash/staged.json")
            self.assertEqual(mod.main([*args, "--urls-file", str(retry)]), 1)
            self.assertEqual(json.loads(out.read_bytes()), final)

    def test_retry_rechecks_previous_success_without_fetching_missing_origin(self):
        mod = _load_stage_module()
        with tempfile.TemporaryDirectory() as tmp, patch.object(mod, "_rclone_stat", return_value=None), \
                patch.object(mod, "_curl_download") as download, patch.object(mod, "_rclone_upload") as upload:
            with self.assertRaisesRegex(RuntimeError, "missing"):
                mod.stage_one("https://example.org/a", "drive:stash", work_dir=Path(tmp),
                              expected_size=1, header_args=[], recheck_only=True)
            download.assert_not_called()
            upload.assert_not_called()

    def test_repeated_disconnect_retains_unchecked_entries_separately(self):
        mod = _load_stage_module()
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(mod.shutil, "which", return_value="/usr/bin/rclone"), \
                patch.object(mod, "_rclone_stat") as stat, patch.object(mod, "_rclone_upload") as upload, \
                patch.object(mod, "_curl_download") as download:
            td = Path(tmp)
            src, out = td / "plan.txt", td / "staged.json"
            src.write_text("https://example.org/a\nhttps://example.org/b\n")
            old = [{"source_url": f"https://example.org/{n}", "output_name": n,
                    "staged_path": f"drive:stash/{n}", "size": 20, "sha256": n * 64} for n in "ab"]
            out.write_text(json.dumps(mod._build_manifest_dict("drive:stash", None, old)))
            args = ["--urls-file", str(src), "--remote", "drive:stash", "--manifest-out", str(out),
                    "--skip-existing", "--sync-remote-manifest"]
            stat.side_effect = [(20, None), RuntimeError("offline"), (20, None), (20, None)]
            self.assertEqual(mod.main(args), 1)
            interim = json.loads(out.read_bytes())
            self.assertEqual(interim["incomplete_count"], 1)
            self.assertEqual([it["output_name"] for it in interim["items"]], ["a"])
            self.assertEqual(interim["pending_items"], old[1:])
            self.assertEqual(mod.main(args), 0)
            final = json.loads(out.read_bytes())
            self.assertEqual(final["incomplete_count"], 0)
            self.assertNotIn("pending_items", final)
            self.assertEqual([it["output_name"] for it in final["items"]], ["a", "b"])
            self.assertEqual(upload.call_count, 2)
            download.assert_not_called()

    def test_failed_out_cannot_replace_input_or_credentials(self):
        mod = _load_stage_module()
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(mod.shutil, "which", return_value="/usr/bin/rclone"), \
                patch.object(mod, "stage_one", side_effect=RuntimeError("failed")) as stage, \
                patch.object(mod, "_rclone_upload") as upload:
            td = Path(tmp)
            src, out = td / "failed_stage.json", td / "staged.json"
            initial = json.dumps([{"url": "https://example.org/a"}])
            src.write_text(initial)
            args = ["--urls-file", str(src), "--remote", "drive:stash", "--manifest-out", str(out),
                    "--continue-on-error"]
            self.assertEqual(mod.main([*args, "--failed-out", str(src)]), 1)
            stage.assert_not_called()
            self.assertEqual(mod.main(args), 1)
            self.assertEqual(src.read_text(), initial)
            self.assertTrue((td / "failed_stage.1.json").is_file())
            self.assertFalse(out.exists())
            upload.assert_not_called()

    def test_skip_requires_remote_evidence(self):
        mod = _load_stage_module()
        url = "https://example.org/a.tif"
        previous = {(url, "a.tif"): {"size": 20, "sha256": "f" * 64}}
        with tempfile.TemporaryDirectory() as tmp, patch.object(mod, "_rclone_stat") as stat:
            kwargs = dict(work_dir=Path(tmp), header_args=[], skip_existing=True, existing_items=previous)
            for remote in ((19, None), (20, "a" * 64)):
                stat.return_value = remote
                with self.assertRaises(RuntimeError):
                    mod.stage_one(url, "drive:dir", **kwargs)
            stat.return_value = (20, None)
            with self.assertRaises(RuntimeError):
                mod.stage_one(url, "drive:dir", expected_sha256="b" * 64, **kwargs)
            entry = mod.stage_one(url, "drive:dir", openlist_prefix="/new", **kwargs)
            self.assertEqual(entry["staged_path"], "/new/a.tif")
            self.assertEqual(entry["verified"], "prior-sha256+remote-size")


if __name__ == "__main__":
    unittest.main()
