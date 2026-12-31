from __future__ import annotations

import base64
import hashlib
import http.server
import json
import os
import re
import signal
import subprocess
import sys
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
    stats = {"max_inflight_parts": 0, "deleted_parts": 0, "deleted_jobs": 0, "seen_upstream_headers": [],
             "plans": 0, "writes": 0, "delete_attempts": 0}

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
                stats["plans"] += 1
                if body.get("upstream_headers"):
                    stats["seen_upstream_headers"].append(body["upstream_headers"])
                job = {"u": body["url"], "c": int(body.get("chunk_size_mb", 128)) * 1024 * 1024}
                jid = base64.urlsafe_b64encode(json.dumps(job).encode()).decode().rstrip("=")
                plan = {
                    "job_id": jid, "url": job["u"], "size": len(upstream_payload),
                    "ranged": support_range, "chunk_size": job["c"],
                    "parts": (len(upstream_payload) + job["c"] - 1) // job["c"],
                }
                if stats.get("fault") == "parts":
                    plan["parts"] += 1
                if stats.get("fault") == "version":
                    plan["http_validator"] = {"header": "etag", "value": f'"v{stats["plans"]}"'}
                self._send_json(plan)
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
                    stats["writes"] += 1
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
                if stats.get("fault") == "interrupt":
                    stats["get_started"].set()
                    stats["release_get"].wait(8)
                self.send_response(200)
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                try:
                    self.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
            self._send_json({"error": "not found"}, 404)

        def do_DELETE(self):
            if not self._check_auth():
                return
            m = re.match(r"^/transfer/([A-Za-z0-9_-]+)/part/(\d+)$", self.path)
            if m:
                key = f"{m.group(1)}/{int(m.group(2)):06d}"
                stats["delete_attempts"] += 1
                if stats.get("fault") == "delete":
                    self._send_json({"error": "temporarily unavailable"}, 503)
                    return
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
                self.server.metadata_calls += 1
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
                if self.server.mode == "bad-json-shape":
                    res = []
                elif self.server.mode == "metadata-change" and self.server.metadata_calls > 1:
                    res["data"]["modified"] = "2026-12-17T00:00:00Z"
                elif self.server.mode == "size-mismatch":
                    res["data"]["size"] += 1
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
            self.server.data_requests.append((self.headers.get("Range"), self.headers.get("If-Match"),
                                              self.headers.get("Authorization")))
            if self.server.mode in ("single", "metadata-change"):
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("ETag", '"v1"')
                self.end_headers()
                try:
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
            m = re.match(r"^bytes=(\d+)-(\d+)$", self.headers.get("Range") or "")
            start, end = int(m.group(1)), min(int(m.group(2)), len(payload) - 1)
            chunk = payload[start : end + 1]
            changed = start > 0 and self.server.mode == "etag-change"
            self.send_response(206)
            self.send_header("ETag", '"v2"' if changed else '"v1"')
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()
            try:
                self.wfile.write(b"x" * len(chunk) if changed else chunk)
            except (BrokenPipeError, ConnectionResetError):
                pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    srv.mode = "normal"
    srv.data_requests = []
    srv.metadata_calls = 0
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


class RelayTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix", "requires POSIX signals")
    def test_sigint_drains_r2_before_exit(self):
        root = Path(__file__).resolve().parents[1]
        clients = {"python": [sys.executable, str(root / "scripts/drill.py"), "pull", "--engine", "stdlib"]}
        if os.environ.get("DRILL_RUST_BIN"):
            clients["rust"] = [str(Path(os.environ["DRILL_RUST_BIN"]).resolve()), "pull"]
        for name, client in clients.items():
            for batch in (False, True):
                with self.subTest(client=name, batch=batch):
                    self._check_sigint(client, batch)

    def _check_sigint(self, client, batch):
        srv, url, store, stats = _start_mock_cf_worker(b"R" * (2 * 1024 * 1024))
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        stats.update(fault="interrupt", get_started=threading.Event(), release_get=threading.Event())
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "scene.tif"
            # Keep another part queued on the R2 space budget while the first GET is blocked.
            command = [*client, "--relay", "cf-r2", "--worker-url", url, "--no-edge-race",
                       "--allow-http", "--concurrency", "2", "--max-inflight-gib", "0.0009765625",
                       "--chunk-mib", "1", "--retries", "0"]
            if batch:
                listing = Path(tmp) / "urls.txt"
                listing.write_text("https://example.org/scene.tif\nhttps://example.org/b.tif\nhttps://example.org/c.tif\n")
                command += ["--list", str(listing), "--out-dir", tmp, "--file-concurrency", "2"]
            else:
                command += ["https://example.org/scene.tif", "--output", str(dest)]
            env = dict(os.environ, DRILL_CF_TOKEN="secret-tok", DRILL_NO_DEFAULT_CONFIG="1",
                       NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
            with subprocess.Popen(command, cwd=tmp, env=env, encoding="utf-8",
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
                try:
                    self.assertTrue(stats["get_started"].wait(8))
                    self.assertEqual(len(store), 1)
                    proc.send_signal(signal.SIGINT)
                    # Keep the response on hold until the CLI acknowledges the interrupt.
                    acknowledged = threading.Event()
                    def read_notice():
                        for line in proc.stderr:
                            if "中断" in line:
                                acknowledged.set()
                                return
                    reader = threading.Thread(target=read_notice, daemon=True)
                    reader.start()
                    self.assertTrue(acknowledged.wait(5))
                    reader.join(timeout=1)
                    stats["release_get"].set()
                    stdout, stderr = proc.communicate(timeout=10)
                    self.assertEqual(proc.returncode, 130, (stdout, stderr))
                finally:
                    stats["release_get"].set()
                    if proc.poll() is None:
                        proc.kill()
            self.assertFalse(list(Path(tmp).glob("*.tif")))
            self.assertEqual((stats["writes"], stats["deleted_parts"], stats["deleted_jobs"]), (1, 1, 1))
            self.assertEqual(len(store), 0)
            resumed = subprocess.run(command, cwd=tmp, env=env, capture_output=True, timeout=12)
            self.assertEqual(resumed.returncode, 0, resumed.stderr)
            report = json.loads(resumed.stdout)
            items = report["completed"] if batch else [report]
            self.assertEqual(len(items), 3 if batch else 1)
            self.assertEqual(sum(it["resumed_bytes"] for it in items), 1024 * 1024)
            self.assertEqual(len(store), 0)

    def test_r2_clients_fail_closed_and_sweep_unconfirmed_parts(self):
        payload = b"R" * (2 * 1024 * 1024)
        srv, url, store, stats = _start_mock_cf_worker(payload)
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        root = Path(__file__).resolve().parents[1]
        clients = {s: [sys.executable, str(root / "scripts/drill.py"), "pull", "--engine", s]
                   for s in ("stdlib", "curl")}
        if os.environ.get("DRILL_RUST_BIN"):
            clients["rust"] = [str(Path(os.environ["DRILL_RUST_BIN"]).resolve()), "pull"]
        with tempfile.TemporaryDirectory() as tmp:
            for client, cmd in clients.items():
                for fault, chunk, plans in (("parts", "1", 1), ("version", "auto", 2),
                                            ("oversize", "2", 1), ("delete", "1", 1)):
                    with self.subTest(client=client, fault=fault):
                        stats.update(fault=fault, writes=0, plans=0, deleted_jobs=0, delete_attempts=0)
                        out = Path(tmp) / f"{client}-{fault}.bin"
                        result = subprocess.run(
                            [*cmd, "--relay", "cf-r2", "--worker-url", url, "--no-edge-race", "--allow-http",
                             "--max-inflight-gib", "0.0009765625", "--concurrency", "2", "--chunk-mib", chunk,
                             "--retries", "0", "https://example.org/scene.bin", "--output", str(out)],
                            cwd=tmp, encoding="utf-8", capture_output=True, timeout=15,
                            env=dict(os.environ, DRILL_CF_TOKEN="secret-tok", DRILL_NO_DEFAULT_CONFIG="1",
                                     PYTHONUTF8="1", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1"),
                        )
                        self.assertEqual(result.returncode, 1, (result.stdout, result.stderr))
                        self.assertNotIn("Traceback", result.stderr)
                        self.assertNotIn("panicked", result.stderr)
                        self.assertEqual(stats["plans"], plans, result.stderr)
                        self.assertEqual(stats["writes"], int(fault == "delete"))
                        self.assertEqual(stats["delete_attempts"], 2 if fault == "delete" else 0)
                        self.assertEqual(stats["deleted_jobs"], int(fault == "delete"))
                        self.assertFalse(out.exists())
                        self.assertFalse(store)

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

    def test_openlist_signed_data_and_metadata_must_agree(self):
        payload = b"A" * (1024 * 1024 + 128)
        server, url = _start_mock_openlist(payload)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        script = str(Path(__file__).resolve().parents[1] / "scripts" / "drill.py")
        clients = {s: [sys.executable, script] for s in ("stdlib", "curl")}
        if os.environ.get("DRILL_RUST_BIN"):
            clients["rust"] = [str(Path(os.environ["DRILL_RUST_BIN"]).resolve())]
        with tempfile.TemporaryDirectory() as tmp:
            token = Path(tmp) / "fixture.token"
            token.write_text("fixture-private-value\n")
            for name, cmd in clients.items():
                for mode in ("single", "normal", "metadata-change", "etag-change", "size-mismatch", "bad-json-shape"):
                    with self.subTest(client=name, mode=mode):
                        server.mode, server.metadata_calls = mode, 0
                        server.data_requests.clear()
                        out = Path(tmp) / f"{name}-{mode}.bin"
                        common = ["--relay", "openlist", "--base-url", url, "--allow-http", "--no-edge-race",
                                  "--token-file", str(token), "--target", "/drive/scene.bin"]
                        if name != "rust":
                            common += ["--engine", name]
                        env = dict(os.environ, DRILL_NO_DEFAULT_CONFIG="1", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
                        if mode == "single":
                            probe = subprocess.run([*cmd, "probe", *common], env=env, capture_output=True, timeout=10)
                            self.assertEqual(probe.returncode, 0, probe.stderr)
                            self.assertFalse(json.loads(probe.stdout)["ranged"])
                            server.data_requests.clear()
                        proc = subprocess.run([*cmd, "pull", *common, "--output", str(out), "--retries", "0",
                                               "--chunk-mib", "1", "--concurrency", "1"],
                                              env=env, capture_output=True, timeout=12)
                        self.assertNotIn(b"Traceback", proc.stderr)
                        self.assertNotIn(b"abc123", proc.stdout + proc.stderr)
                        self.assertNotIn(b"fixture-private-value", proc.stdout + proc.stderr)
                        self.assertTrue(all(auth is None for _, _, auth in server.data_requests))
                        if mode in ("normal", "single"):
                            self.assertEqual(proc.returncode, 0, proc.stderr)
                            self.assertEqual(out.read_bytes(), payload)
                            self.assertEqual(server.data_requests[0][:2], ("bytes=0-0", None))
                            self.assertTrue(all(tag == '"v1"' for _, tag, _ in server.data_requests[1:]))
                        else:
                            self.assertEqual(proc.returncode, 1, proc.stdout)
                            self.assertFalse(out.exists())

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
