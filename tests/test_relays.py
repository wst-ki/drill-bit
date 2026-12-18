from __future__ import annotations

import base64
import hashlib
import http.server
import json
import re
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from drill_bit.client import DownloadError, HttpClient
from drill_bit.relays.cf_proxy import CfProxyRelay
from drill_bit.relays.cf_r2 import CfR2Relay
from drill_bit.relays.colab_rclone import ColabRcloneRelay, generate_colab_stage_bundle
from drill_bit.relays.openlist import OpenListRelay
from drill_bit.source import SourceTarget


def _start_mock_cf_worker(upstream_payload: bytes, *, support_range: bool = True, token: str = "secret-tok"):
    r2_store: dict[str, bytes] = {}
    lock = threading.Lock()
    stats = {"max_inflight_parts": 0, "deleted_parts": 0, "deleted_jobs": 0, "seen_upstream_headers": []}

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _send_json(self, data, status=200):
            raw = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _check_auth(self):
            if self.headers.get("Authorization") != f"Bearer {token}":
                self._send_json({"error": "unauthorized"}, 401)
                return False
            return True

        def do_POST(self):
            if not self._check_auth():
                return
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
            if self.path == "/transfer":
                if body.get("upstream_headers"):
                    stats["seen_upstream_headers"].append(body["upstream_headers"])
                job = {"u": body["url"], "c": int(body.get("chunk_size_mb", 128)) * 1024 * 1024}
                jid = base64.urlsafe_b64encode(json.dumps(job).encode()).decode().rstrip("=")
                self._send_json(
                    {
                        "job_id": jid,
                        "url": job["u"],
                        "size": len(upstream_payload),
                        "ranged": support_range,
                        "chunk_size": job["c"],
                        "parts": (len(upstream_payload) + job["c"] - 1) // job["c"],
                    }
                )
                return

            m = re.match(r"^/transfer/([A-Za-z0-9_-]+)/part/(\d+)$", self.path)
            if m:
                if not support_range:
                    self._send_json({"error": "no range"}, 502)
                    return
                jid, part = m.group(1), int(m.group(2))
                padded = jid + "=" * ((4 - len(jid) % 4) % 4)
                job = json.loads(base64.urlsafe_b64decode(padded))
                start = part * job["c"]
                end = min(start + job["c"], len(upstream_payload)) - 1
                chunk = upstream_payload[start : end + 1]
                key = f"{jid}/{part:06d}"
                with lock:
                    r2_store[key] = chunk
                    stats["max_inflight_parts"] = max(stats["max_inflight_parts"], len(r2_store))
                self._send_json({"part": part, "size": len(chunk), "stored": True})
                return
            self._send_json({"error": "not found"}, 404)

        def do_GET(self):
            if not self._check_auth():
                return
            parsed = urlsplit(self.path)
            if parsed.path == "/proxy":
                if self.headers.get("X-Drill-Upstream-Headers"):
                    stats["seen_upstream_headers"].append(json.loads(self.headers["X-Drill-Upstream-Headers"]))
                rng = self.headers.get("Range")
                if support_range and rng:
                    m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
                    start, end = int(m.group(1)), min(int(m.group(2)), len(upstream_payload) - 1)
                    chunk = upstream_payload[start : end + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {start}-{end}/{len(upstream_payload)}")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.end_headers()
                    self.wfile.write(chunk)
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(upstream_payload)))
                self.end_headers()
                try:
                    self.wfile.write(upstream_payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return

            m = re.match(r"^/transfer/([A-Za-z0-9_-]+)/part/(\d+)$", parsed.path)
            if m:
                key = f"{m.group(1)}/{int(m.group(2)):06d}"
                with lock:
                    chunk = r2_store.get(key)
                if chunk is None:
                    self._send_json({"error": "missing"}, 404)
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
                return
            self._send_json({"error": "not found"}, 404)

        def do_DELETE(self):
            if not self._check_auth():
                return
            m = re.match(r"^/transfer/([A-Za-z0-9_-]+)/part/(\d+)$", self.path)
            if m:
                key = f"{m.group(1)}/{int(m.group(2)):06d}"
                with lock:
                    if key in r2_store:
                        del r2_store[key]
                        stats["deleted_parts"] += 1
                self._send_json({"deleted": key})
                return
            m2 = re.match(r"^/transfer/([A-Za-z0-9_-]+)$", self.path)
            if m2:
                jid = m2.group(1)
                with lock:
                    leftover = [k for k in r2_store if k.startswith(jid + "/")]
                    for k in leftover:
                        del r2_store[k]
                    stats["deleted_jobs"] += 1
                self._send_json({"job_id": jid, "deleted": len(leftover)})
                return
            self._send_json({"error": "not found"}, 404)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}", r2_store, stats


def _start_mock_openlist(payload: bytes):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
            if self.path == "/api/auth/login":
                res = {"code": 200, "data": {"token": "ol-tok"}}
            elif self.path == "/api/fs/list":
                res = {
                    "code": 200,
                    "data": {
                        "total": 1,
                        "content": [{"name": "scene.tif", "size": len(payload), "is_dir": False, "modified": "2026-12-16T00:00:00Z"}],
                    },
                }
            elif self.path == "/api/fs/get":
                p = body["path"]
                res = {
                    "code": 200,
                    "data": {
                        "name": Path(p).name,
                        "size": len(payload),
                        "is_dir": False,
                        "modified": "2026-12-16T00:00:00Z",
                        "raw_url": f"/p{p}?sign=abc123",
                    },
                }
            else:
                self.send_response(404)
                self.end_headers()
                return
            raw = json.dumps(res).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if not self.path.startswith("/p/") or "sign=" not in self.path:
                self.send_response(403)
                self.end_headers()
                return
            m = re.match(r"^bytes=(\d+)-(\d+)$", self.headers.get("Range") or "")
            start, end = int(m.group(1)), min(int(m.group(2)), len(payload) - 1)
            chunk = payload[start : end + 1]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()
            self.wfile.write(chunk)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


class RelayTests(unittest.TestCase):
    def test_cf_r2_sliding_window_and_immediate_delete(self):
        # 3.2 MiB payload -> 4 chunks at 1 MiB; cap R2 inflight to ~2 MiB (max 2 parts)
        payload = (b"LANDSAT8_SCENE_" * 250_000)[: 3 * 1024 * 1024 + 200_000]
        expected_sha = hashlib.sha256(payload).hexdigest()
        srv, worker_url, r2_store, stats = _start_mock_cf_worker(payload, support_range=True)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "landsat.tif"
                relay = CfR2Relay(
                    HttpClient(allow_http=True, engine="stdlib"),
                    worker_url=worker_url,
                    token="secret-tok",
                    max_inflight_gib=2 / 1024,  # 2 MiB window
                    allow_http=True,
                )
                target = SourceTarget(
                    kind="http",
                    source="https://example.org/landsat.tif",
                    expected_sha256=expected_sha,
                    headers={"Authorization": "Bearer upstream-secret"},
                )
                report = relay.pull(target, out, chunk_mib=1, concurrency=4)
                self.assertEqual(out.read_bytes(), payload)
                self.assertEqual(report["sha256"], expected_sha)
                self.assertEqual(len(r2_store), 0)
                self.assertEqual(stats["deleted_parts"], 4)
                self.assertEqual(stats["deleted_jobs"], 1)
                self.assertLessEqual(stats["max_inflight_parts"], 2)
                self.assertTrue(any(h.get("Authorization") == "Bearer upstream-secret" for h in stats["seen_upstream_headers"]))
        finally:
            srv.shutdown()
            srv.server_close()

    def test_cf_r2_rejects_non_range_source(self):
        payload = b"NO_RANGE_DATA" * 100
        srv, worker_url, _, _ = _start_mock_cf_worker(payload, support_range=False)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                relay = CfR2Relay(
                    HttpClient(allow_http=True, engine="stdlib"),
                    worker_url=worker_url,
                    token="secret-tok",
                    allow_http=True,
                )
                with self.assertRaises(DownloadError):
                    relay.pull(SourceTarget(kind="http", source="https://example.org/file.bin"), Path(tmp) / "f.bin")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_cf_proxy_range_and_non_range(self):
        payload = b"SENTINEL2_TILE_" * 90_000
        expected_sha = hashlib.sha256(payload).hexdigest()
        for ranged in (True, False):
            srv, worker_url, _, stats = _start_mock_cf_worker(payload, support_range=ranged)
            try:
                with tempfile.TemporaryDirectory() as tmp:
                    out = Path(tmp) / "tile.zip"
                    relay = CfProxyRelay(
                        HttpClient(allow_http=True, engine="stdlib"),
                        worker_url=worker_url,
                        token="secret-tok",
                        allow_http=True,
                    )
                    report = relay.pull(
                        SourceTarget(
                            kind="http",
                            source="https://example.org/tile.zip",
                            expected_sha256=expected_sha,
                            headers={"Cookie": "session=xyz"},
                        ),
                        out,
                        chunk_mib=1,
                        concurrency=2,
                    )
                    self.assertEqual(out.read_bytes(), payload)
                    self.assertEqual(report["sha256"], expected_sha)
                    self.assertTrue(any(h.get("Cookie") == "session=xyz" for h in stats["seen_upstream_headers"]))
            finally:
                srv.shutdown()
                srv.server_close()

    def test_openlist_relay_list_and_pull(self):
        payload = b"OPENLIST_DATA_" * 95_000
        expected_sha = hashlib.sha256(payload).hexdigest()
        srv, base_url = _start_mock_openlist(payload)
        try:
            relay = OpenListRelay(
                HttpClient(allow_http=True, engine="stdlib"),
                base_url=base_url,
                username="admin",
                password="pw",
                allow_http=True,
            )
            listing = relay.list_directory("/onedrive/data")
            self.assertEqual(listing["content"][0]["name"], "scene.tif")
            with tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "scene.tif"
                report = relay.pull(
                    SourceTarget(kind="openlist", source="/onedrive/data/scene.tif", expected_sha256=expected_sha),
                    out,
                    chunk_mib=1,
                    concurrency=2,
                )
                self.assertEqual(out.read_bytes(), payload)
                self.assertEqual(report["sha256"], expected_sha)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_colab_stage_bundle_generation(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = generate_colab_stage_bundle(
                [SourceTarget(kind="http", source="https://example.org/a.tif", output_name="a.tif")],
                out_dir=Path(tmp) / "bundle",
                rclone_remote="onedrive:staging",
                openlist_prefix="/onedrive/staging",
            )
            self.assertTrue(Path(bundle["urls_file"]).is_file())
            self.assertTrue(Path(bundle["stage_plan"]).is_file())
            self.assertTrue(Path(bundle["instructions"]).is_file())
            plan = json.loads(Path(bundle["stage_plan"]).read_text(encoding="utf-8"))
            self.assertEqual(plan["relay_hint"], "openlist")
            self.assertEqual(plan["items"][0]["staged_path"], "/onedrive/staging/a.tif")

    def test_colab_rclone_relay_accepts_direct_rclone_target_without_remote_arg(self):
        relay = ColabRcloneRelay(rclone_remote=None)
        target = SourceTarget(
            kind="rclone",
            source="onedrive:staging/sub/scene.tif",
            output_name="scene.tif",
        )
        self.assertEqual(relay._remote_path(target), "onedrive:staging/sub/scene.tif")
        with self.assertRaises(DownloadError):
            relay._remote_path(SourceTarget(kind="http", source="https://example.org/a.tif"))


if __name__ == "__main__":
    unittest.main()
