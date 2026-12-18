from __future__ import annotations

import http.server
import io
import json
import os
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from drill_bit.cli import main as cli_main


def _start_mock_worker_for_doctor(token: str = "doctor-secret-token"):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_GET(self):
            if self.path == "/health":
                body = json.dumps(
                    {
                        "ok": True,
                        "service": "drill-bit-cf-worker",
                        "r2_enabled": False,
                        "probe_endpoint": "/probe",
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if self.path.startswith("/probe"):
                if self.headers.get("Authorization") != f"Bearer {token}":
                    self.send_response(401)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                payload = b"D" * 65536
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            self.send_response(404)
            self.end_headers()

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://localhost:{srv.server_address[1]}"


class DoctorTests(unittest.TestCase):
    def test_doctor_worker_auth_ok_and_401_failure(self):
        secret = "doctor-secret-token"
        srv, worker_url = _start_mock_worker_for_doctor(secret)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                good_tok = Path(tmp) / "good.token"
                good_tok.write_text(secret, encoding="utf-8")
                bad_tok = Path(tmp) / "bad.token"
                bad_tok.write_text("wrong-token", encoding="utf-8")

                # 1) Valid token -> exit 0, auth_ok=True, recommendation=cf-proxy, secret not leaked
                out_ok = io.StringIO()
                with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}), redirect_stdout(out_ok):
                    rc_ok = cli_main(
                        [
                            "doctor",
                            "--worker-url",
                            worker_url,
                            "--cf-token-file",
                            str(good_tok),
                            "--candidate",
                            "127.0.0.1",
                            "--speed-bytes",
                            "65536",
                            "--skip-direct",
                            "--timeout",
                            "2",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                            "--json",
                        ]
                    )
                self.assertEqual(rc_ok, 0)
                raw_ok = out_ok.getvalue()
                self.assertNotIn(secret, raw_ok)
                rep_ok = json.loads(raw_ok)
                self.assertTrue(rep_ok["direct"]["skipped"])
                self.assertTrue(rep_ok["worker"]["configured"])
                self.assertTrue(rep_ok["worker"]["auth_ok"])
                self.assertEqual(rep_ok["worker"]["recommended_ip"], "127.0.0.1")
                self.assertEqual(rep_ok["worker"]["selection_mode"], "throughput")
                self.assertEqual(rep_ok["recommendation"]["relay"], "cf-proxy")

                # 2) Wrong token -> exit 1, auth_ok=False
                out_bad = io.StringIO()
                with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}), redirect_stdout(out_bad):
                    rc_bad = cli_main(
                        [
                            "doctor",
                            "--worker-url",
                            worker_url,
                            "--cf-token-file",
                            str(bad_tok),
                            "--candidate",
                            "127.0.0.1",
                            "--speed-bytes",
                            "0",
                            "--skip-direct",
                            "--timeout",
                            "2",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                            "--json",
                        ]
                    )
                self.assertEqual(rc_bad, 1)
                rep_bad = json.loads(out_bad.getvalue())
                self.assertFalse(rep_bad["worker"]["auth_ok"])
                self.assertNotIn("wrong-token", out_bad.getvalue())
        finally:
            srv.shutdown()
            srv.server_close()

    def test_doctor_no_routes_returns_1(self):
        out = io.StringIO()
        with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}), redirect_stdout(out):
            rc = cli_main(["doctor", "--skip-direct", "--engine", "stdlib", "--json"])
        self.assertEqual(rc, 1)
        rep = json.loads(out.getvalue())
        self.assertTrue(rep["direct"]["skipped"])
        self.assertFalse(rep["worker"]["configured"])
        self.assertFalse(rep["openlist"]["configured"])
        self.assertEqual(rep["recommendation"]["relay"], "colab-rclone")


if __name__ == "__main__":
    unittest.main()
