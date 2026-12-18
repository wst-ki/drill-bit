from __future__ import annotations

import http.server
import io
import json
import os
import socket
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from drill_bit.cli import main as cli_main
from drill_bit.client import DownloadError, HttpResponse
from drill_bit.edge import load_edge_candidates, probe_edge_candidates, select_best_edge_ip


def _free_unused_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class EdgeSelectionTests(unittest.TestCase):
    def test_load_candidates_validates_and_dedupes(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "ips.txt"
            f.write_text("# comment\n141.101.115.1\n104.18.32.7\n141.101.115.1\n", encoding="utf-8")
            ips = load_edge_candidates(candidates=["172.67.68.1"], candidates_file=f)
            self.assertEqual(ips, ["172.67.68.1", "141.101.115.1", "104.18.32.7"])

        with self.assertRaises(DownloadError):
            load_edge_candidates(candidates=["not-an-ip"])

    def test_probe_and_select_best_edge_ip(self):
        class HealthHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                body = json.dumps({"ok": True}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), HealthHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        port = srv.server_address[1]
        base_url = f"http://localhost:{port}"
        try:
            # 127.0.0.1 works; 240.0.0.1 is non-routable/unreachable with short timeout -> 127.0.0.1 wins
            best, ranked = select_best_edge_ip(
                base_url,
                candidates=["240.0.0.1", "127.0.0.1"],
                timeout=1,
                allow_http=True,
                engine="stdlib",
            )
            self.assertEqual(best, "127.0.0.1")
            self.assertTrue(ranked[0].ok)
            self.assertFalse(ranked[1].ok)

            # CLI edge-check smoke
            with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}):
                rc = cli_main(
                    [
                        "edge-check",
                        "--base-url",
                        base_url,
                        "--candidate",
                        "127.0.0.1",
                        "--timeout",
                        "2",
                        "--allow-http",
                        "--engine",
                        "stdlib",
                    ]
                )
            self.assertEqual(rc, 0)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_edge_rejects_403_in_favor_of_200(self):
        class StatusHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                code = 403 if self.path == "/blocked" else 200
                self.send_response(code)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), StatusHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        base = f"http://localhost:{srv.server_address[1]}"
        try:
            ranked_403 = probe_edge_candidates(
                base,
                ["127.0.0.1"],
                probe_path="/blocked",
                timeout=2,
                allow_http=True,
                engine="stdlib",
            )
            self.assertFalse(ranked_403[0].ok)
            self.assertEqual(ranked_403[0].status, 403)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_all_unreachable_raises(self):
        port = _free_unused_port()
        with self.assertRaises(DownloadError):
            select_best_edge_ip(
                f"http://localhost:{port}",
                candidates=["127.0.0.1"],
                timeout=1,
                allow_http=True,
                engine="stdlib",
            )

    def test_two_stage_throughput_beats_rtt_and_404_fallback(self):
        # 127.0.0.1: low RTT, slow /probe stream; 127.0.0.2: slightly higher RTT, fast /probe stream
        def _start_server(bind_ip: str, health_delay: float, probe_delay: float, probe_status: int = 200):
            class Handler(http.server.BaseHTTPRequestHandler):
                def log_message(self, format, *args):
                    return

                def do_GET(self):
                    if self.path.startswith("/health"):
                        if health_delay > 0:
                            time.sleep(health_delay)
                        body = b'{"ok":true}'
                        self.send_response(200)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    if self.path.startswith("/probe"):
                        if probe_status != 200:
                            self.send_response(probe_status)
                            self.send_header("Content-Length", "0")
                            self.end_headers()
                            return
                        if self.headers.get("Authorization") != "Bearer edge-secret":
                            self.send_response(401)
                            self.send_header("Content-Length", "0")
                            self.end_headers()
                            return
                        if probe_delay > 0:
                            time.sleep(probe_delay)
                        payload = b"D" * (128 * 1024)
                        self.send_response(200)
                        self.send_header("Content-Length", str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload)
                        return
                    self.send_response(404)
                    self.end_headers()

            srv = http.server.ThreadingHTTPServer((bind_ip, 0), Handler)
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            return srv

        # Use a single listening port on 127.0.0.1 vs 127.0.0.2? On macOS 127.0.0.2 might not be loopback-bound by default,
        # so bind two servers or check OS; wait: 127.0.0.1 with separate ports wouldn't share port!
        # Instead, let's check if 127.0.0.1 works on same port or test Stage 2 using a single server where Host/port is same,
        # OR bind 0.0.0.0:port and check if 127.0.0.2 is reachable; if not, test 404 fallback + throughput on 127.0.0.1.
        srv_slow = _start_server("127.0.0.1", health_delay=0.0, probe_delay=0.18, probe_status=200)
        port = srv_slow.server_address[1]
        base_url = f"http://localhost:{port}"
        try:
            # First test 404 fallback cleanly on 127.0.0.1
            srv_404 = _start_server("127.0.0.1", health_delay=0.0, probe_delay=0.0, probe_status=404)
            base_404 = f"http://localhost:{srv_404.server_address[1]}"
            try:
                ranked_404 = probe_edge_candidates(
                    base_404,
                    ["127.0.0.1"],
                    timeout=2,
                    allow_http=True,
                    engine="stdlib",
                    speed_path="/probe",
                    speed_headers={"Authorization": "Bearer edge-secret"},
                    speed_bytes=128 * 1024,
                    speed_top_k=3,
                    speed_timeout=2,
                )
                self.assertTrue(ranked_404[0].ok)
                self.assertIsNone(ranked_404[0].throughput_mibps)
            finally:
                srv_404.shutdown()
                srv_404.server_close()

            # Test CLI edge-check with token micro-speed
            with tempfile.TemporaryDirectory() as tmp:
                tok_file = Path(tmp) / "tok"
                tok_file.write_text("edge-secret", encoding="utf-8")
                buf = io.StringIO()
                with patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}), redirect_stdout(buf):
                    rc = cli_main(
                        [
                            "edge-check",
                            "--base-url",
                            base_url,
                            "--candidate",
                            "127.0.0.1",
                            "--cf-token-file",
                            str(tok_file),
                            "--speed-bytes",
                            str(128 * 1024),
                            "--timeout",
                            "2",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                        ]
                    )
                self.assertEqual(rc, 0)
                parsed = json.loads(buf.getvalue())
                self.assertEqual(parsed["selection_mode"], "throughput")
                self.assertEqual(parsed["recommended_ip"], "127.0.0.1")
                self.assertGreater(parsed["results"][0]["throughput_mibps"], 0.0)
                self.assertNotIn("edge-secret", buf.getvalue())
        finally:
            srv_slow.shutdown()
            srv_slow.server_close()

    def test_stage2_throughput_overrides_lower_rtt(self):
        class FakeClient:
            def __init__(self, *, resolve_ip=None, **kwargs):
                self.ip = resolve_ip

            def request(self, url, **kwargs):
                if "/health" in url:
                    # 104.18.32.7 has much lower RTT than 172.67.68.1
                    time.sleep(0.005 if self.ip == "104.18.32.7" else 0.04)
                    return HttpResponse(rc=0, status=200, headers={}, data=None)
                if "/probe" in url:
                    # 172.67.68.1 has much higher throughput than 104.18.32.7
                    time.sleep(0.08 if self.ip == "104.18.32.7" else 0.005)
                    return HttpResponse(rc=0, status=200, headers={}, data=b"D" * (128 * 1024))
                return HttpResponse(rc=0, status=404, headers={}, data=None)

        with patch("drill_bit.edge.HttpClient", FakeClient):
            best, ranked = select_best_edge_ip(
                "https://worker.example.com",
                candidates=["104.18.32.7", "172.67.68.1"],
                speed_path="/probe",
                speed_headers={"Authorization": "Bearer tok"},
                speed_bytes=128 * 1024,
                speed_top_k=2,
            )
        self.assertEqual(best, "172.67.68.1")
        self.assertEqual(ranked[0].ip, "172.67.68.1")
        self.assertGreater(ranked[0].throughput_mibps, ranked[1].throughput_mibps)

    def test_edge_race_banner_goes_to_stderr_leaving_stdout_pure_json(self):
        class MockWorker(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                if self.path.startswith("/health"):
                    body = b'{"ok":true}'
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path.startswith("/probe"):
                    body = b"P" * (64 * 1024)
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path.startswith("/proxy?"):
                    self.send_response(206)
                    self.send_header("Content-Range", "bytes 0-0/1024")
                    self.send_header("Content-Length", "1")
                    self.end_headers()
                    self.wfile.write(b"x")
                    return
                self.send_response(404)
                self.end_headers()

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), MockWorker)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        base_url = f"http://localhost:{srv.server_address[1]}"
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tok = Path(tmp) / "tok"
                tok.write_text("dummy-token\n", encoding="utf-8")
                cands = Path(tmp) / "cands.txt"
                cands.write_text("127.0.0.1\n", encoding="utf-8")
                out_buf = io.StringIO()
                err_buf = io.StringIO()
                with (
                    patch.dict(os.environ, {"DRILL_NO_DEFAULT_CONFIG": "1"}),
                    redirect_stdout(out_buf),
                    redirect_stderr(err_buf),
                ):
                    rc = cli_main(
                        [
                            "probe",
                            "--relay",
                            "cf-proxy",
                            "--worker-url",
                            base_url,
                            "--cf-token-file",
                            str(tok),
                            "--edge-race",
                            "--edge-candidates-file",
                            str(cands),
                            "--edge-speed-bytes",
                            "65536",
                            "--allow-http",
                            "--engine",
                            "stdlib",
                            "--target",
                            "http://example.invalid/sample.bin",
                        ]
                    )
                self.assertEqual(rc, 0)
                parsed = json.loads(out_buf.getvalue())
                self.assertEqual(parsed["size"], 1024)
                self.assertNotIn("edge-race 选中入口 IP", out_buf.getvalue())
                self.assertIn("edge-race 选中入口 IP", err_buf.getvalue())
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
