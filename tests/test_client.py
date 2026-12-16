from __future__ import annotations

import hashlib
import http.server
import json
import re
import tempfile
import threading
import time
import unittest
from pathlib import Path

from drill_bit.client import DownloadError, HttpClient, run_chunked_download
from drill_bit.relays.direct import DirectRelay
from drill_bit.source import SourceTarget


def _start_range_server(payload: bytes, *, support_range: bool = True):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_GET(self):
            rng = self.headers.get("Range")
            if support_range and rng:
                m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
                if not m:
                    self.send_response(416)
                    self.end_headers()
                    return
                start, end = int(m.group(1)), min(int(m.group(2)), len(payload) - 1)
                chunk = payload[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            try:
                self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


class ClientEngineTests(unittest.TestCase):
    def test_direct_chunked_curl_and_stdlib(self):
        payload = (b"REMOTE_SENSING_BAND_DATA_" * 120_000)[: 2 * 1024 * 1024 + 12345]
        expected_sha = hashlib.sha256(payload).hexdigest()
        srv, base = _start_range_server(payload, support_range=True)
        try:
            for engine in ("curl", "stdlib"):
                with tempfile.TemporaryDirectory() as tmp:
                    out = Path(tmp) / f"scene_{engine}.tif"
                    client = HttpClient(allow_http=True, engine=engine)
                    relay = DirectRelay(client)
                    report = relay.pull(
                        SourceTarget(kind="http", source=f"{base}/scene.tif", expected_sha256=expected_sha),
                        out,
                        chunk_mib=1,
                        concurrency=3,
                    )
                    self.assertEqual(out.read_bytes(), payload)
                    self.assertEqual(report["sha256"], expected_sha)
                    self.assertTrue(report["expected_sha256_verified"])
                    self.assertFalse((out.parent / f".{out.name}.drill-parts").exists())
        finally:
            srv.shutdown()
            srv.server_close()

    def test_direct_non_range_fallback(self):
        payload = b"NON_RANGE_ARCHIVE" * 5000
        expected_sha = hashlib.sha256(payload).hexdigest()
        srv, base = _start_range_server(payload, support_range=False)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "archive.tar.gz"
                relay = DirectRelay(HttpClient(allow_http=True, engine="stdlib"))
                report = relay.pull(
                    SourceTarget(kind="http", source=f"{base}/archive.tar.gz", expected_sha256=expected_sha),
                    out,
                )
                self.assertEqual(out.read_bytes(), payload)
                self.assertEqual(report["mode"], "single-stream")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_resume_from_partial_checkpoint(self):
        payload = b"A" * (1024 * 1024) + b"B" * (512 * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()
        calls = []

        def flaky_fetch(idx, start, end, count, target):
            calls.append(idx)
            if idx == 1 and calls.count(1) == 1:
                raise DownloadError("simulated interruption on part 1")
            target.write_bytes(payload[start : end + 1])

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "resumable.tif"
            identity = {"url": "https://example.org/resumable.tif", "size": len(payload)}
            with self.assertRaises(DownloadError):
                run_chunked_download(
                    output=out,
                    total_size=len(payload),
                    identity=identity,
                    fetch_part=flaky_fetch,
                    chunk_mib=1,
                    concurrency=1,
                    retries=0,
                )
            folder = out.parent / f".{out.name}.drill-parts"
            self.assertTrue((folder / "000000.part").is_file())
            self.assertFalse((folder / "000001.part").exists())

            report = run_chunked_download(
                output=out,
                total_size=len(payload),
                identity=identity,
                fetch_part=flaky_fetch,
                chunk_mib=1,
                concurrency=1,
                retries=0,
                expected_sha256=expected_sha,
            )
            self.assertEqual(out.read_bytes(), payload)
            self.assertEqual(report["resumed_bytes"], 1024 * 1024)
            self.assertEqual(report["new_completed_bytes"], 512 * 1024)
            # Part 0 must not be re-downloaded on resume
            self.assertEqual(calls.count(0), 1)

    def test_max_bytes_overflow_rejected(self):
        payload = b"X" * (200 * 1024)
        srv, base = _start_range_server(payload, support_range=False)
        try:
            for engine in ("curl", "stdlib"):
                client = HttpClient(allow_http=True, engine=engine)
                if engine == "stdlib":
                    with self.assertRaises(DownloadError):
                        client.request(f"{base}/big.bin", max_bytes=1024)
                else:
                    resp = client.request(f"{base}/big.bin", max_bytes=1024)
                    self.assertNotEqual(resp.rc, 0)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_low_speed_stall_guard_curl_and_stdlib(self):
        class StallHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                self.send_response(206)
                self.send_header("Content-Range", "bytes 0-1023/1024")
                self.send_header("Content-Length", "1024")
                self.end_headers()
                try:
                    self.wfile.flush()
                    time.sleep(3.0)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), StallHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        url = f"http://127.0.0.1:{srv.server_address[1]}/stall.bin"
        try:
            for engine in ("curl", "stdlib"):
                with tempfile.TemporaryDirectory() as tmp:
                    out = Path(tmp) / f"part_{engine}.bin"
                    client = HttpClient(
                        allow_http=True,
                        engine=engine,
                        timeout=10,
                        low_speed_limit=1024,
                        low_speed_time=1,
                    )
                    started = time.monotonic()
                    resp = client.request(url, target=out, byte_range="0-1023", max_bytes=1024)
                    elapsed = time.monotonic() - started
                    self.assertEqual(resp.rc, 28)
                    self.assertLess(elapsed, 2.8)
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
