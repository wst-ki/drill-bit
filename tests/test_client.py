from __future__ import annotations

import hashlib
import http.server
import io
import json
import re
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from drill_bit.client import (
    DownloadError,
    HttpClient,
    _ProgressTracker,
    _RetryablePartError,
    bounded_map,
    choose_adaptive_chunk_mib,
    publish_file,
    resolve_chunk_mib,
    run_chunked_download,
)
from drill_bit.config import ConfigError, parse_chunk_mib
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
    def test_write_failure_is_not_saved_as_partial_progress(self):
        class NoSpace(io.BytesIO):
            def flush(self):
                raise OSError("no space left")

        payload = b"bounded-response"
        srv, base = _start_range_server(payload)
        try:
            client = HttpClient(engine="stdlib", allow_http=True)
            with patch.object(Path, "open", return_value=NoSpace()):
                with self.assertRaisesRegex(DownloadError, "本地文件写入失败"):
                    client.request(base, target=Path("unused"), target_offset=0,
                                   byte_range=f"0-{len(payload)-1}", max_bytes=len(payload))
        finally:
            srv.shutdown()
            srv.server_close()

    def test_publish_never_replaces_a_concurrent_writer(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "pending"
            dest = Path(tmp) / "final"
            src.write_bytes(b"verified")
            dest.write_bytes(b"other writer")
            with self.assertRaises(DownloadError):
                publish_file(src, dest)
            self.assertEqual(dest.read_bytes(), b"other writer")
            self.assertEqual(src.read_bytes(), b"verified")
            with patch("drill_bit.client._rename_exclusive", return_value=False):
                with self.assertRaises(DownloadError):
                    publish_file(src, dest)
                self.assertEqual(dest.read_bytes(), b"other writer")

    def test_scheduler_stops_consuming_input_on_failure(self):
        submitted = []
        stop = threading.Event()

        def stream():
            for idx in range(1000):
                submitted.append(idx)
                yield idx

        def worker(idx):
            if idx == 0:
                stop.set()
                raise DownloadError("failed")
            stop.wait(2)

        with self.assertRaisesRegex(DownloadError, "failed"):
            list(bounded_map(worker, stream(), 3, stop))
        self.assertLessEqual(len(submitted), 3)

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
            state = json.loads((folder / "state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["storage"], "direct")
            self.assertTrue((folder / "data.downloading").is_file())
            self.assertEqual((folder / "data.downloading").stat().st_size, len(payload))
            self.assertIn("0", state["completed"])
            self.assertNotIn("1", state["completed"])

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
            self.assertEqual(report["storage_mode"], "direct")
            self.assertEqual(report["resumed_bytes"], 1024 * 1024)
            self.assertEqual(report["new_completed_bytes"], 512 * 1024)
            # Part 0 must not be re-downloaded on resume
            self.assertEqual(calls.count(0), 1)

    def test_resume_legacy_parts_checkpoint(self):
        payload = b"L" * (1024 * 1024) + b"M" * (512 * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()
        part0 = payload[: 1024 * 1024]
        part0_sha = hashlib.sha256(part0).hexdigest()
        calls: list[int] = []

        def fetch(idx, start, end, count, target):
            calls.append(idx)
            target.write_bytes(payload[start : end + 1])

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "legacy_v02.tif"
            folder = out.parent / f".{out.name}.drill-parts"
            folder.mkdir(mode=0o700)
            (folder / "000000.part").write_bytes(part0)
            identity = {"relay": "direct", "url": "https://example.org/legacy_v02.tif", "size": len(payload)}
            legacy_state = {
                "version": 1,
                "identity": identity,
                "size": len(payload),
                "chunk_bytes": 1024 * 1024,
                "completed": {"0": {"bytes": len(part0), "sha256": part0_sha}},
            }
            (folder / "state.json").write_text(json.dumps(legacy_state), encoding="utf-8")

            report = run_chunked_download(
                output=out,
                total_size=len(payload),
                identity=identity,
                fetch_part=fetch,
                chunk_mib=1,
                concurrency=1,
                retries=0,
                expected_sha256=expected_sha,
            )
            self.assertEqual(out.read_bytes(), payload)
            self.assertEqual(report["storage_mode"], "parts")
            self.assertEqual(report["resumed_bytes"], len(part0))
            self.assertEqual(calls, [1])

    def test_intra_chunk_range_resume_curl_and_stdlib(self):
        payload = bytes((i * 31 + 7) % 256 for i in range(1024 * 1024))
        expected_sha = hashlib.sha256(payload).hexdigest()
        cut = 400 * 1024
        seen_ranges: list[str] = []
        lock = threading.Lock()
        first_drop_done = {"flag": False}

        class PartialDropHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                rng = self.headers.get("Range") or ""
                with lock:
                    seen_ranges.append(rng)
                m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
                if not m:
                    self.send_response(416)
                    self.end_headers()
                    return
                start, end = int(m.group(1)), min(int(m.group(2)), len(payload) - 1)
                if start == 0 and end == 0:
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes 0-0/{len(payload)}")
                    self.send_header("Content-Length", "1")
                    self.end_headers()
                    self.wfile.write(payload[:1])
                    return
                chunk = payload[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                should_drop = False
                with lock:
                    if not first_drop_done["flag"] and start == 0:
                        first_drop_done["flag"] = True
                        should_drop = True
                if should_drop:
                    self.wfile.write(chunk[:cut])
                    self.wfile.flush()
                    self.close_connection = True
                    return
                self.wfile.write(chunk)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), PartialDropHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        try:
            for engine in ("curl", "stdlib"):
                with lock:
                    seen_ranges.clear()
                    first_drop_done["flag"] = False
                with tempfile.TemporaryDirectory() as tmp:
                    out = Path(tmp) / f"intra_{engine}.tif"
                    relay = DirectRelay(HttpClient(allow_http=True, engine=engine, timeout=10))
                    report = relay.pull(
                        SourceTarget(kind="http", source=f"{base}/intra.tif", expected_sha256=expected_sha),
                        out,
                        chunk_mib=1,
                        concurrency=1,
                        retries=2,
                    )
                    self.assertEqual(out.read_bytes(), payload)
                    self.assertEqual(report["sha256"], expected_sha)
                    self.assertEqual(report["storage_mode"], "direct")
                    self.assertIn(f"bytes={cut}-{len(payload) - 1}", seen_ranges)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_edge_failover_rotation_on_stall(self):
        client = HttpClient(edge_ips=["104.18.32.7", "172.67.68.1", "141.101.115.1"], engine="stdlib")
        self.assertEqual(client.current_edge_ip(), "104.18.32.7")
        # Two workers reporting the same failed IP only rotate once.
        self.assertEqual(client.rotate_edge_ip("104.18.32.7"), "172.67.68.1")
        self.assertIsNone(client.rotate_edge_ip("104.18.32.7"))
        self.assertEqual(client.current_edge_ip(), "172.67.68.1")

        pool_client = HttpClient(edge_ips=["104.18.32.7", "172.67.68.1"], engine="stdlib")
        payload = b"F" * 65536
        expected_sha = hashlib.sha256(payload).hexdigest()
        seen_ips: list[str | None] = []

        def fetch_direct(_idx, start, end, count, data_path, offset, on_bytes):
            ip = pool_client.current_edge_ip()
            seen_ips.append(ip)
            if ip == "104.18.32.7":
                raise _RetryablePartError("simulated stall on first edge IP")
            with data_path.open("r+b") as fh:
                fh.seek(offset)
                fh.write(payload[start : end + 1])
            if on_bytes:
                on_bytes(count)

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "failover.bin"
            report = run_chunked_download(
                output=out,
                total_size=len(payload),
                identity={"url": "https://example.org/failover.bin", "size": len(payload)},
                fetch_part_direct=fetch_direct,
                chunk_mib=1,
                concurrency=1,
                retries=2,
                get_edge_ip=pool_client.current_edge_ip,
                on_retry_rotate=pool_client.rotate_edge_ip,
                expected_sha256=expected_sha,
            )
            self.assertEqual(out.read_bytes(), payload)
            self.assertEqual(report["sha256"], expected_sha)
            self.assertEqual(seen_ips, ["104.18.32.7", "172.67.68.1"])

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

    def test_adaptive_chunk_sizing_and_config_parsing(self):
        mib = 1024 * 1024
        self.assertEqual(choose_adaptive_chunk_mib(2 * mib, 4), 8)
        self.assertEqual(choose_adaptive_chunk_mib(8 * mib, 4), 8)
        self.assertEqual(choose_adaptive_chunk_mib(10 * mib, 4), 4)
        self.assertEqual(choose_adaptive_chunk_mib(20 * mib, 4), 8)
        self.assertEqual(choose_adaptive_chunk_mib(152 * mib, 4), 32)
        self.assertEqual(choose_adaptive_chunk_mib(512 * mib, 4), 128)
        self.assertEqual(choose_adaptive_chunk_mib(500 * mib, 8), 32)
        self.assertEqual(choose_adaptive_chunk_mib(2048 * mib, 8), 128)

        self.assertIsNone(parse_chunk_mib(None))
        self.assertIsNone(parse_chunk_mib("auto"))
        self.assertIsNone(parse_chunk_mib("AUTO"))
        self.assertEqual(parse_chunk_mib(64), 64)
        self.assertEqual(parse_chunk_mib("32"), 32)
        with self.assertRaises(ConfigError):
            parse_chunk_mib(0)
        with self.assertRaises(ConfigError):
            parse_chunk_mib(True)
        with self.assertRaises(ConfigError):
            parse_chunk_mib("invalid")

    def test_auto_chunk_resumes_existing_fixed_checkpoint(self):
        payload = b"A" * (1024 * 1024) + b"B" * (1024 * 1024) + b"C" * (512 * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()
        calls: list[int] = []

        def flaky_fetch(idx, start, end, count, target):
            calls.append(idx)
            if idx == 2 and calls.count(2) == 1:
                raise DownloadError("interrupt at part 2")
            target.write_bytes(payload[start : end + 1])

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "legacy_fixed.tif"
            identity = {"relay": "direct", "url": "https://example.org/legacy_fixed.tif", "size": len(payload)}
            with self.assertRaises(DownloadError):
                run_chunked_download(
                    output=out,
                    total_size=len(payload),
                    identity=identity,
                    fetch_part=flaky_fetch,
                    chunk_mib=1,
                    chunk_mode="fixed",
                    concurrency=1,
                    retries=0,
                )

            eff_chunk_mib, mode = resolve_chunk_mib(out, len(payload), 4, None)
            self.assertEqual(eff_chunk_mib, 1)
            self.assertEqual(mode, "auto")

            report = run_chunked_download(
                output=out,
                total_size=len(payload),
                identity=identity,
                fetch_part=flaky_fetch,
                chunk_mib=eff_chunk_mib,
                chunk_mode=mode,
                concurrency=1,
                retries=0,
                expected_sha256=expected_sha,
            )
            self.assertEqual(out.read_bytes(), payload)
            self.assertEqual(report["chunk_mib"], 1)
            self.assertEqual(report["chunk_mode"], "auto")
            self.assertEqual(report["resumed_bytes"], 2 * 1024 * 1024)
            self.assertEqual(calls.count(0), 1)
            self.assertEqual(calls.count(1), 1)

    def test_progress_tracker_sub_bytes_rollback(self):
        tracker = _ProgressTracker(
            total_size=10_000,
            total_parts=2,
            initial_done_bytes=0,
            initial_done_parts=0,
            enabled=False,
        )
        tracker.add_bytes(1000)
        tracker.sub_bytes(400)
        self.assertEqual(tracker.live_bytes, 600)
        tracker.sub_bytes(9999)
        self.assertEqual(tracker.live_bytes, 0)
        tracker.add_bytes(-50)
        self.assertEqual(tracker.live_bytes, 0)

    def test_follow_redirects_curl_and_stdlib(self):
        payload = bytes((i * 17 + 3) % 256 for i in range(256 * 1024))
        expected_sha = hashlib.sha256(payload).hexdigest()
        seen_auth: list[str | None] = []
        lock = threading.Lock()

        class TargetHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                with lock:
                    seen_auth.append(self.headers.get("Authorization"))
                rng = self.headers.get("Range")
                if rng:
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
                self.wfile.write(payload)

        target_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), TargetHandler)
        threading.Thread(target=target_srv.serve_forever, daemon=True).start()
        target_port = target_srv.server_address[1]

        class RedirectHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                # Cross-origin redirect: localhost -> 127.0.0.1 (different host/port)
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{target_port}/asset.bin")
                self.send_header("Content-Length", "0")
                self.end_headers()

        redir_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), RedirectHandler)
        threading.Thread(target=redir_srv.serve_forever, daemon=True).start()
        redir_url = f"http://localhost:{redir_srv.server_address[1]}/redirect.bin"

        try:
            for engine in ("curl", "stdlib"):
                with lock:
                    seen_auth.clear()
                with tempfile.TemporaryDirectory() as tmp:
                    out = Path(tmp) / f"redir_{engine}.bin"
                    client = HttpClient(allow_http=True, follow_redirects=True, engine=engine)
                    relay = DirectRelay(client)
                    report = relay.pull(
                        SourceTarget(
                            kind="http",
                            source=redir_url,
                            expected_sha256=expected_sha,
                            headers={"Authorization": "Bearer secret-upstream-tok"},
                        ),
                        out,
                        chunk_mib=1,
                        concurrency=1,
                    )
                    self.assertEqual(out.read_bytes(), payload)
                    self.assertEqual(report["sha256"], expected_sha)
                    self.assertTrue(all(a is None for a in seen_auth), f"{engine} leaked auth header: {seen_auth}")
        finally:
            redir_srv.shutdown()
            redir_srv.server_close()
            target_srv.shutdown()
            target_srv.server_close()


if __name__ == "__main__":
    unittest.main()
