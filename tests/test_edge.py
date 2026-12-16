from __future__ import annotations

import http.server
import json
import socket
import tempfile
import threading
import unittest
from pathlib import Path

from drill_bit.cli import main as cli_main
from drill_bit.client import DownloadError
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


if __name__ == "__main__":
    unittest.main()
