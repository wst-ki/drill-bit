from __future__ import annotations

import hashlib
import http.server
import io
import json
import os
import re
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from drill_bit.cli import main as cli_main


def _start_batch_and_worker_server(files: dict[str, bytes], *, token: str = "setup-secret-tok"):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _serve_payload(self, data: bytes):
            rng = self.headers.get("Range")
            if rng:
                m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
                if not m:
                    self.send_response(416)
                    self.end_headers()
                    return
                start, end = int(m.group(1)), min(int(m.group(2)), len(data) - 1)
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/health":
                body = b'{"ok":true,"r2_enabled":false,"probe_endpoint":"/probe"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path.startswith("/proxy?"):
                if self.headers.get("Authorization") != f"Bearer {token}":
                    self.send_response(401)
                    self.end_headers()
                    return
                from urllib.parse import parse_qs, urlsplit
                qs = parse_qs(urlsplit(self.path).query)
                target = qs.get("url", [""])[0]
                name = target.rsplit("/", 1)[-1]
                if name in files:
                    self._serve_payload(files[name])
                    return
                self.send_response(404)
                self.end_headers()
                return
            name = self.path.lstrip("/")
            if name in files:
                self._serve_payload(files[name])
                return
            self.send_response(404)
            self.end_headers()

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


class BatchAndSetupTests(unittest.TestCase):
    def test_batch_parallel_skip_existing_and_failed_manifest(self):
        f1 = b"ALPHA_" * 20_000
        f2 = b"BETA__" * 25_000
        sha1 = hashlib.sha256(f1).hexdigest()
        sha2 = hashlib.sha256(f2).hexdigest()
        srv, base = _start_batch_and_worker_server({"a.tif": f1, "b.tif": f2})
        try:
            with tempfile.TemporaryDirectory() as tmp:
                td = Path(tmp)
                out_dir = td / "out"
                manifest = td / "batch.json"
                manifest.write_text(
                    json.dumps(
                        {
                            "items": [
                                {"url": f"{base}/a.tif", "output_name": "a.tif", "size": len(f1), "sha256": sha1},
                                {"url": f"{base}/b.tif", "output_name": "b.tif", "size": len(f2), "sha256": sha2},
                                {"url": f"{base}/missing.tif", "output_name": "missing.tif"},
                            ]
                        }
                    ),
                    encoding="utf-8",
                )

                buf1 = io.StringIO()
                with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}), redirect_stdout(buf1):
                    rc1 = cli_main(
                        [
                            "pull",
                            "--relay",
                            "direct",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                            "--list",
                            str(manifest),
                            "--out-dir",
                            str(out_dir),
                            "--file-concurrency",
                            "2",
                            "--concurrency",
                            "4",
                            "--skip-existing",
                            "--continue-on-error",
                        ]
                    )
                self.assertEqual(rc1, 1)
                rep1 = json.loads(buf1.getvalue())
                self.assertEqual(len(rep1["completed"]), 2)
                self.assertEqual(len(rep1["failed"]), 1)
                fm_path = Path(rep1["failed_manifest"])
                self.assertTrue(fm_path.is_file())
                fm_data = json.loads(fm_path.read_text(encoding="utf-8"))
                self.assertEqual(fm_data["items"][0]["output_name"], "missing.tif")

                # Re-run same manifest with --skip-existing -> a.tif and b.tif are skipped!
                buf2 = io.StringIO()
                with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}), redirect_stdout(buf2):
                    rc2 = cli_main(
                        [
                            "pull",
                            "--relay",
                            "direct",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                            "--list",
                            str(manifest),
                            "--out-dir",
                            str(out_dir),
                            "--skip-existing",
                            "--continue-on-error",
                        ]
                    )
                self.assertEqual(rc2, 1)
                rep2 = json.loads(buf2.getvalue())
                self.assertEqual(len(rep2["completed"]), 0)
                self.assertEqual(len(rep2["skipped"]), 2)
                self.assertTrue(all(x["verified"] == "sha256" for x in rep2["skipped"]))

                # Corrupted existing file must be rejected by --skip-existing
                bad_dir = td / "bad_out"
                bad_dir.mkdir()
                (bad_dir / "a.tif").write_bytes(b"corrupt")
                bad_manifest = td / "only_a.json"
                bad_manifest.write_text(
                    json.dumps({"items": [{"url": f"{base}/a.tif", "output_name": "a.tif", "size": len(f1)}]}),
                    encoding="utf-8",
                )
                with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}):
                    rc_bad = cli_main(
                        [
                            "pull",
                            "--relay",
                            "direct",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                            "--list",
                            str(bad_manifest),
                            "--out-dir",
                            str(bad_dir),
                            "--skip-existing",
                        ]
                    )
                self.assertEqual(rc_bad, 1)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_setup_non_interactive_and_one_line_pull(self):
        payload = b"SETUP_ONE_LINE_" * 10_000
        expected_sha = hashlib.sha256(payload).hexdigest()
        token = "setup-secret-tok"
        srv, base = _start_batch_and_worker_server({"scene.tif": payload}, token=token)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                td = Path(tmp)
                cfg_path = td / "cfg" / "config.json"
                tok_src = td / "raw.token"
                tok_src.write_text(token + "\n", encoding="utf-8")

                buf_setup = io.StringIO()
                with redirect_stdout(buf_setup):
                    rc_setup = cli_main(
                        [
                            "setup",
                            "--non-interactive",
                            "--output",
                            str(cfg_path),
                            "--relay",
                            "cf-proxy",
                            "--worker-url",
                            base,
                            "--cf-token-file",
                            str(tok_src),
                            "--no-edge-race",
                            "--skip-check",
                            "--allow-http",
                        ]
                    )
                self.assertEqual(rc_setup, 0)
                self.assertTrue(cfg_path.is_file())
                cfg_text = cfg_path.read_text(encoding="utf-8")
                self.assertNotIn(token, cfg_text)
                saved_tok = cfg_path.parent / "transit.token"
                self.assertTrue(saved_tok.is_file())
                if os.name != "nt":
                    self.assertEqual(cfg_path.stat().st_mode & 0o077, 0)
                    self.assertEqual(saved_tok.stat().st_mode & 0o077, 0)

                out_file = td / "scene_pulled.tif"
                buf_pull = io.StringIO()
                with patch.dict(os.environ, {"DRILL_CONFIG": str(cfg_path), "DRILL_NO_DEFAULT_CONFIG": "0",
                                             "DRILL_CF_TOKEN": ""}), redirect_stdout(buf_pull):
                    rc_pull = cli_main(
                        [
                            "pull",
                            f"{base}/scene.tif",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                            "--output",
                            str(out_file),
                        ]
                    )
                self.assertEqual(rc_pull, 0)
                self.assertEqual(out_file.read_bytes(), payload)
                rep = json.loads(buf_pull.getvalue())
                self.assertEqual(rep["sha256"], expected_sha)
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
