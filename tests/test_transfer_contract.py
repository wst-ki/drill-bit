"""Black-box download tests. Set DRILL_RUST_BIN to exercise both CLIs and resume across them."""
from __future__ import annotations

import hashlib
import http.server
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
MIB = 1024 * 1024
PAYLOAD = bytes(range(251)) * 6000
CUT = 320 * 1024


class Fixture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        fixture = self.server
        header = self.headers.get("Range")
        fixture.paths.append(self.path)
        proxy_headers = json.loads(self.headers.get("X-Drill-Upstream-Headers", "{}"))
        match = self.headers.get("If-Match") or proxy_headers.get("If-Match")
        fixture.requests.append((header, match))
        fixture.modified_requests.append(self.headers.get("If-Unmodified-Since") or proxy_headers.get("If-Unmodified-Since"))
        if fixture.temporary and fixture.temporary[0][0] == header:
            _, status = fixture.temporary.pop(0)
            self.send_error(status)
            return
        if self.path == "/empty":
            self.send_response(416 if header else 200)
            if header:
                self.send_header("Content-Range", "bytes */0")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path in fixture.unavailable:
            self.send_error(404)
            return
        if fixture.single:
            body = PAYLOAD
            if not header and fixture.late_output:
                fixture.late_output.write_bytes(b"other writer")
            self.send_response(200)
        else:
            start, end = map(int, re.fullmatch(r"bytes=(\d+)-(\d+)", header).groups())
            if fixture.hold_second and start >= MIB:
                ready, release = fixture.hold_second
                ready.set()
                release.wait(12)
            body = PAYLOAD[start:end + 1]
            self.send_response(206)
            self.send_header("Content-Range", fixture.bad_range or f"bytes {start}-{end}/{len(PAYLOAD)}")
        if fixture.etag:
            # Simulate an origin ignoring preconditions, with same-length but different contents.
            if fixture.changed and header != "bytes=0-0":
                body = b"Z" * len(body)
                self.send_header("ETag", '"different"')
            else:
                self.send_header("ETag", fixture.etag)
        if fixture.modified:
            self.send_header("Last-Modified", fixture.modified)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if fixture.drop and len(body) > CUT:
            body = body[:CUT]
            self.close_connection = True
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


class TransferContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Fixture)
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"
        cls.url = cls.base + "/scene.bin"
        cls.engines = ["stdlib", "curl"]
        if os.environ.get("DRILL_RUST_BIN"):
            cls.engines.append("rust")
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.server.requests = []
        self.server.paths = []
        self.server.unavailable = {"/missing"}
        self.server.modified_requests = []
        self.server.temporary = []
        self.server.modified = None
        self.server.drop = self.server.changed = self.server.single = False
        self.server.late_output = self.server.bad_range = None
        self.server.hold_second = None
        self.server.etag = '"first"'
        self.chunk_mib = 1

    def cli(self, engine, *args, relay="direct", success=True, retries=0):
        if engine == "rust":
            cmd = [str(Path(os.environ["DRILL_RUST_BIN"]).resolve()), "pull"]
        else:
            cmd = [sys.executable, str(ROOT / "scripts" / "drill.py"), "pull", "--engine", engine]
        if relay == "cf-proxy":
            cmd += ["--worker-url", self.base]
        proc = subprocess.run(
            [*cmd, "--relay", relay, "--allow-http", "--chunk-mib", str(self.chunk_mib),
             "--retries", str(retries), "--concurrency", "1", *map(str, args)],
            capture_output=True, cwd=self.root, encoding="utf-8", timeout=20,
            env=dict(os.environ, DRILL_NO_DEFAULT_CONFIG="1", DRILL_CF_TOKEN="fixture",
                     RCLONE_CONFIG=os.devnull, RCLONE_CONFIG_DRILLFIX_TYPE="local",
                     NO_PROXY="127.0.0.1", no_proxy="127.0.0.1", PYTHONUTF8="1"),
        )
        self.assertNotIn("Traceback", proc.stderr)
        self.assertNotIn("panicked", proc.stderr)
        self.assertEqual(proc.returncode, 0 if success else 1, (proc.stdout, proc.stderr))
        return json.loads(proc.stdout) if proc.stdout else {}

    @unittest.skipUnless(os.name == "posix", "requires POSIX process locks")
    def test_competing_writer_then_abrupt_restart(self):
        py = [sys.executable, str(ROOT / "scripts" / "drill.py"), "pull", "--engine", "stdlib"]
        writers = [(py, "stdlib")]
        if "rust" in self.engines:
            rust = [str(Path(os.environ["DRILL_RUST_BIN"]).resolve()), "pull"]
            writers = [(py, "rust"), (rust, "stdlib")]
        for writer, reader in writers:
            with self.subTest(resuming=reader):
                out = self.root / reader
                folder = self.root / f".{reader}.drill-parts"
                ready, release = threading.Event(), threading.Event()
                self.server.hold_second = (ready, release)
                env = dict(os.environ, DRILL_NO_DEFAULT_CONFIG="1", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
                with subprocess.Popen([*writer, "--relay", "direct", "--allow-http", self.url, "--output", str(out),
                                       "--chunk-mib", "1", "--concurrency", "1", "--retries", "0"],
                                      env=env, cwd=self.root, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as active:
                    try:
                        self.assertTrue(ready.wait(8))
                        state = (folder / "state.json").read_bytes()
                        self.assertEqual(list(json.loads(state)["completed"]), ["0"])
                        self.cli(reader, self.url, "--output", out, success=False)
                        self.assertIsNone(active.poll())
                        self.assertEqual((folder / "state.json").read_bytes(), state)
                        self.assertFalse(out.exists())
                    finally:
                        if active.poll() is None:
                            active.kill()
                        active.wait(timeout=5)
                        release.set()
                        self.server.hold_second = None
                # This name may already exist after a crash. A replacement must use its own temp file.
                reserved = folder / "state.tmp"
                reserved.write_bytes(b"keep")
                self.server.requests.clear()
                report = self.cli(reader, self.url, "--output", out)
                self.assertEqual(report["resumed_bytes"], MIB)
                self.assertEqual(out.read_bytes(), PAYLOAD)
                self.assertNotIn((f"bytes=0-{MIB-1}", '"first"'), self.server.requests)
                self.assertTrue(reserved.exists())
                self.assertEqual(reserved.read_bytes(), b"keep")

    def test_partial_resume_across_engines(self):
        self.chunk_mib = 2
        for i, engine in enumerate(self.engines):
            other = self.engines[(i + 1) % len(self.engines)]
            with self.subTest(writer=engine, reader=other):
                out = self.root / engine
                self.server.drop = True
                self.cli(engine, self.url, "--output", out, success=False)
                state = json.loads((self.root / f".{engine}.drill-parts/state.json").read_text())
                self.assertEqual(state["partial"]["0"]["written"], CUT)
                self.assertFalse(out.exists())
                self.server.drop = False
                self.server.requests.clear()
                report = self.cli(other, self.url, "--output", out)
                self.assertEqual(out.read_bytes(), PAYLOAD)
                self.assertEqual(report["resumed_bytes"], CUT)
                self.assertEqual(report["new_completed_bytes"], len(PAYLOAD) - CUT)
                self.assertIn((f"bytes={CUT}-{len(PAYLOAD) - 1}", '"first"'), self.server.requests)

    def test_corrupt_partial_never_becomes_a_verified_chunk(self):
        self.chunk_mib = 2
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                self.server.drop = True
                self.cli(engine, self.url, "--output", out, success=False)
                data = self.root / f".{engine}.drill-parts/data.downloading"
                with data.open("r+b") as stream:
                    stream.write(b"bad")
                self.server.drop = False
                report = self.cli(engine, self.url, "--output", out)
                self.assertEqual(report["resumed_bytes"], 0)
                self.assertTrue(out.read_bytes() == PAYLOAD, "delivered corrupted prefix")

    def test_changed_object_is_rejected(self):
        self.server.changed = True
        for engine in self.engines:
            for relay in ("direct", "cf-proxy"):
                with self.subTest(engine=engine, relay=relay):
                    self.server.requests.clear()
                    out = self.root / f"{engine}-{relay}"
                    self.cli(engine, self.url, "--output", out, relay=relay, success=False)
                    self.assertFalse(out.exists())
                    self.assertIn((f"bytes=0-{MIB - 1}", '"first"'), self.server.requests)

    def test_changed_object_on_resume_preserves_checkpoint(self):
        self.chunk_mib = 2
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                self.server.etag = '"first"'
                self.server.drop = True
                self.cli(engine, self.url, "--output", out, success=False)
                state = self.root / f".{engine}.drill-parts/state.json"
                before = state.read_bytes()
                self.server.drop = False
                self.server.etag = '"second"'
                self.server.requests.clear()
                self.cli(engine, self.url, "--output", out, success=False)
                self.assertEqual(self.server.requests, [("bytes=0-0", None)])
                self.assertEqual(state.read_bytes(), before)
                self.assertFalse(out.exists())

    def test_malformed_probe_does_not_create_checkpoint(self):
        self.server.bad_range = f"bytes 1-1/{len(PAYLOAD)}"
        for engine in self.engines:
            with self.subTest(engine=engine):
                self.server.requests.clear()
                self.cli(engine, self.url, "--output", engine, success=False)
                self.assertEqual(self.server.requests, [("bytes=0-0", None)])
                self.assertFalse((self.root / f".{engine}.drill-parts").exists())

    def test_strict_manifest_preflight_and_skip(self):
        digest = hashlib.sha256(PAYLOAD).hexdigest()
        manifest = self.root / "plan.json"
        manifest.write_text(json.dumps([{"url": self.url, "sha256": digest},
                                        {"url": self.base + "/other.bin", "size": len(PAYLOAD)}]))
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                self.cli(engine, "--list", manifest, "--out-dir", out, "--require-sha256", success=False)
                self.assertFalse(out.exists())
                out.write_bytes(PAYLOAD)
                args = (self.url, "--output", out, "--skip-existing", "--require-sha256")
                self.cli(engine, *args, success=False)
                report = self.cli(engine, *args, "--expected-sha256", digest)
                self.assertEqual(report["verified"], "sha256")
                self.assertEqual(self.server.requests, [])

    def test_retry_probe_and_non_range_but_not_404(self):
        self.server.single = True
        for engine in self.engines:
            with self.subTest(engine=engine):
                self.server.requests.clear()
                self.server.temporary = [("bytes=0-0", 503), (None, 408)]
                out = self.root / engine
                self.cli(engine, self.url, "--output", out, retries=1)
                self.assertTrue(out.read_bytes() == PAYLOAD)
                self.assertEqual(self.server.requests,
                                 [("bytes=0-0", None)] * 2 + [(None, '"first"')] * 2)
                self.server.requests.clear()
                self.cli(engine, self.base + "/missing", "--output", "missing", retries=2, success=False)
                self.assertEqual(self.server.requests, [("bytes=0-0", None)])

    def test_empty_range_requires_successful_full_get(self):
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                self.server.requests.clear()
                self.cli(engine, self.base + "/empty", "--output", out, "--expected-size", 0,
                         "--expected-sha256", hashlib.sha256(b"").hexdigest())
                self.assertEqual(out.read_bytes(), b"")
                self.assertEqual(self.server.requests, [("bytes=0-0", None), (None, None)])

    def test_weak_etag_falls_back_to_last_modified(self):
        self.server.etag = 'W/"weak"'
        self.server.modified = "Mon, 01 Jan 2024 00:00:00 GMT"
        for engine in self.engines:
            for relay in ("direct", "cf-proxy"):
                with self.subTest(engine=engine, relay=relay):
                    self.server.modified_requests.clear()
                    self.cli(engine, self.url, "--output", f"{engine}-{relay}", relay=relay)
                    self.assertEqual(self.server.modified_requests, [None] + [self.server.modified] * 2)
                    self.assertTrue(all(match is None for _, match in self.server.requests))

    def test_missing_data_or_untrusted_prefix_is_restarted(self):
        self.chunk_mib = 2
        for engine in self.engines:
            for damage in ("lost-data", "no-prefix-hash", "invalid-offset"):
                with self.subTest(engine=engine, damage=damage):
                    out = self.root / f"{engine}-{damage}"
                    folder = self.root / f".{out.name}.drill-parts"
                    self.server.drop = True
                    self.cli(engine, self.url, "--output", out, success=False)
                    self.server.drop = False
                    state = folder / "state.json"
                    doc = json.loads(state.read_bytes())
                    if damage == "lost-data":
                        (folder / "data.downloading").unlink()
                    elif damage == "no-prefix-hash":
                        doc["partial"]["0"].pop("sha256")
                    else:
                        doc["partial"]["0"]["written"] = len(PAYLOAD) + 1
                    state.write_text(json.dumps(doc))
                    self.server.requests.clear()
                    if damage == "invalid-offset":
                        self.cli(engine, self.url, "--output", out, success=False)
                        self.assertEqual(self.server.requests, [("bytes=0-0", None)])
                        self.assertEqual(json.loads(state.read_bytes()), doc)
                        self.assertFalse(out.exists())
                    else:
                        report = self.cli(engine, self.url, "--output", out)
                        self.assertEqual(report["resumed_bytes"], 0)
                        self.assertTrue(out.read_bytes() == PAYLOAD)

    def test_legacy_checkpoint_needs_trusted_digest(self):
        self.chunk_mib = 2
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                self.server.etag = None
                self.server.drop = True
                self.cli(engine, self.url, "--output", out, success=False)
                self.server.drop = False
                self.server.etag = '"first"'
                self.server.requests.clear()
                self.cli(engine, self.url, "--output", out, success=False)
                self.assertEqual(self.server.requests, [("bytes=0-0", None)])
                report = self.cli(engine, self.url, "--output", out, "--expected-sha256",
                                  hashlib.sha256(PAYLOAD).hexdigest())
                self.assertEqual(report["resumed_bytes"], CUT)
                self.assertTrue(report["expected_sha256_verified"])

    def test_late_single_stream_output_is_preserved(self):
        self.server.single = True
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                self.server.late_output = out
                self.cli(engine, self.url, "--output", out, success=False)
                self.assertEqual(out.read_bytes(), b"other writer")

    def test_skip_existing_requires_matching_size(self):
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                out.write_bytes(b"truncated")
                self.cli(engine, self.url, "--output", out, "--skip-existing", success=False)
                self.assertEqual(out.read_bytes(), b"truncated")
                out.write_bytes(PAYLOAD)
                skipped = self.cli(engine, self.url, "--output", out, "--skip-existing")
                self.assertTrue(skipped["skipped"])
                self.assertEqual(skipped["verified"], "remote-size")

    def test_expected_digest_and_size(self):
        digest = hashlib.sha256(PAYLOAD).hexdigest()
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / engine
                args = (self.url, "--output", out, "--expected-size", len(PAYLOAD), "--expected-sha256")
                self.cli(engine, *args, "0" * 64, success=False)
                self.assertFalse(out.exists())
                other = self.engines[(self.engines.index(engine) + 1) % len(self.engines)]
                self.cli(other, self.url, "--output", out, success=False)
                self.assertFalse(out.exists(), "omitting an expected hash must not release rejected bytes")
                self.server.single = True
                try:
                    self.cli(other, self.url, "--output", out, success=False)
                    self.assertFalse(out.exists(), "loss of Range support must not downgrade a checkpoint")
                finally:
                    self.server.single = False
                report = self.cli(engine, *args, digest.upper())
                self.assertEqual(report["sha256"], digest)
                self.assertTrue(report["expected_sha256_verified"])
                self.assertEqual(report["new_completed_bytes"], 0)
                self.server.requests.clear()
                skipped = self.cli(engine, *args, digest, "--skip-existing")
                self.assertEqual(skipped["verified"], "sha256")
                self.assertEqual(self.server.requests, [])

    def test_incomplete_stage_status_survives_pull_report(self):
        manifest = self.root / "staged.json"
        manifest.write_text(json.dumps({"items": [{"url": self.url, "size": len(PAYLOAD)}], "incomplete_count": 2}))
        for engine in self.engines:
            with self.subTest(engine=engine):
                dest = self.root / engine
                self.server.requests.clear()
                self.cli(engine, "--list", manifest, "--out-dir", dest, success=False)
                self.assertEqual(self.server.requests, [])
                if engine != "curl":
                    cmd = ([str(Path(os.environ["DRILL_RUST_BIN"]).resolve())] if engine == "rust"
                           else [sys.executable, str(ROOT / "scripts" / "drill.py")])
                    for verb, options in (("probe", ["--relay", "direct"]),
                                          ("stage", ["--rclone-remote", "drive:stash", "--out-dir", str(dest)])):
                        result = subprocess.run(
                            [*cmd, verb, "--list", str(manifest), "--allow-http", *options],
                            cwd=self.root, timeout=15, encoding="utf-8", capture_output=True,
                            env=dict(os.environ, DRILL_NO_DEFAULT_CONFIG="1"),
                        )
                        self.assertEqual(result.returncode, 1, (verb, result.stdout, result.stderr))
                        if verb == "probe":
                            self.assertEqual(json.loads(result.stdout)["incomplete_count"], 2)
                        else:
                            self.assertFalse((dest / "stage_plan.json").exists())
                for args in (("--out-dir", dest), ("--output", dest / "scene.bin", "--skip-existing")):
                    report = self.cli(engine, "--list", manifest, *args, "--continue-on-error", success=False)
                    self.assertEqual(report["incomplete_count"], 2)
                    self.assertTrue((dest / "scene.bin").read_bytes() == PAYLOAD)
                    saved = self.root / "report.json"
                    saved.write_text(json.dumps(report), encoding="utf-8")
                    cmd = ([str(Path(os.environ["DRILL_RUST_BIN"]).resolve())] if engine == "rust"
                           else [sys.executable, str(ROOT / "scripts" / "drill.py")])
                    result = subprocess.run([*cmd, "verify", "--list", str(saved), "--out-dir", str(dest)],
                                            cwd=self.root, timeout=15, encoding="utf-8", capture_output=True)
                    self.assertEqual(result.returncode, 1, (result.stdout, result.stderr))
                    verified = json.loads(result.stdout)
                    self.assertEqual((verified["passed"], verified["source_failures"]), (1, 2))

    def test_bad_manifest_fails_before_network(self):
        manifest = self.root / "plan.json"
        for engine in self.engines:
            for bad in ({"size": True}, {"sha256": "abcd"}, {"output_name": "../other"},
                        {"output_name": "sub\\file"}, {"output_name": ".."},
                        {"url": "https://example.org:90000/data"}, {"url": "https://example.org/x\ny"},
                        {"url": "https://[bad/data"}, {"staged_path": 3}):
                with self.subTest(engine=engine, bad=bad):
                    manifest.write_text(json.dumps([{"url": self.url, **bad}]), encoding="utf-8-sig")
                    self.cli(engine, "--list", manifest, "--out-dir", self.root, success=False)
                    self.assertEqual(self.server.requests, [])
            with self.subTest(engine=engine):
                manifest.write_text(json.dumps([{"url": self.url, "size": 20}]), encoding="utf-8-sig")
                self.cli(engine, "--list", manifest, "--expected-size", 19, success=False)
                self.assertEqual(self.server.requests, [])

    def test_unicode_name_signed_escapes_and_query_only_sources(self):
        for engine in self.engines:
            with self.subTest(engine=engine):
                dest = self.root / engine
                self.server.paths.clear()
                urls = self.root / "urls.txt"
                urls.write_text(f"{self.base}/影像 1.tif?key=a%2Bb%3D&tile=华\n{self.base}/?id=3\n",
                                encoding="utf-8-sig")
                report = self.cli(engine, "--list", urls, "--out-dir", dest)
                self.assertEqual([Path(item["output"]).name for item in report["completed"]],
                                 ["影像 1.tif", "download.bin"])
                self.assertIn("/%E5%BD%B1%E5%83%8F%201.tif?key=a%2Bb%3D&tile=%E5%8D%8E", self.server.paths)
                self.assertIn("/?id=3", self.server.paths)
                self.assertTrue((dest / "影像 1.tif").read_bytes() == PAYLOAD)

    def test_case_only_output_names(self):
        names = ["a.tif", "A.tif"]
        plan = self.root / "case.json"
        plan.write_text(json.dumps({"items": [
            {"url": self.url + str(i), "output_name": name, "size": len(PAYLOAD)}
            for i, name in enumerate(names)
        ]}), encoding="utf-8")
        for engine in self.engines:
            with self.subTest(engine=engine):
                self.server.requests.clear()
                dest = self.root / engine
                args = ("--list", plan, "--out-dir", dest, "--skip-existing")
                if sys.platform in ("win32", "darwin"):
                    self.cli(engine, *args, success=False)
                    self.assertEqual(self.server.requests, [])
                else:
                    report = self.cli(engine, *args)
                    self.assertEqual(len(report["completed"]), 2)

    def test_failed_manifest_cannot_replace_input_or_data(self):
        for engine in self.engines:
            with self.subTest(engine=engine):
                dest = self.root / engine
                dest.mkdir()
                plan = dest / "failed_manifest.json"
                source = json.dumps([
                    {"url": self.url, "output_name": "failed_manifest.1.json"},
                    {"url": self.base + "/missing"},
                ])
                plan.write_text(source, encoding="utf-8-sig")
                report = self.cli(engine, "--list", plan, "--out-dir", dest,
                                  "--continue-on-error", "--file-concurrency", 2, success=False)
                self.assertEqual(plan.read_text(encoding="utf-8-sig"), source)
                self.assertEqual((dest / "failed_manifest.1.json").read_bytes(), PAYLOAD)
                retry = Path(report["failed_manifest"])
                self.assertEqual(retry.name, "failed_manifest.2.json")
                self.assertEqual(json.loads(retry.read_text(encoding="utf-8"))["items"][0]["url"],
                                 self.base + "/missing")

    @unittest.skipUnless(shutil.which("rclone") and os.name == "posix", "requires local rclone")
    def test_rclone_publishes_only_verified_bytes(self):
        src = self.root / "source.bin"
        src.write_bytes(PAYLOAD)
        remote = f"drillfix:{src}"
        digest = hashlib.sha256(PAYLOAD).hexdigest()
        for engine in self.engines:
            with self.subTest(engine=engine):
                out = self.root / f"{engine}.bin"
                args = (remote, "--output", out, "--expected-sha256")
                self.cli(engine, *args, "0" * 64, relay="colab-rclone", success=False)
                self.assertFalse(out.exists())
                report = self.cli(engine, *args, digest, relay="colab-rclone")
                self.assertEqual(report["sha256"], digest)
                self.assertEqual(out.read_bytes(), PAYLOAD)
                skipped = self.cli(engine, remote, "--output", out, "--skip-existing", relay="colab-rclone")
                self.assertEqual(skipped["verified"], "remote-size")
                self.assertFalse(list(self.root.glob(".*rclone*")))

    def test_setup_writes_private_files_without_changing_shared_directory(self):
        clients = {"python": [sys.executable, str(ROOT / "scripts" / "drill.py")]}
        if os.environ.get("DRILL_RUST_BIN"):
            clients["rust"] = [str(Path(os.environ["DRILL_RUST_BIN"]).resolve())]
        for name, cmd in clients.items():
            with self.subTest(client=name):
                work = self.root / name
                work.mkdir()
                if os.name == "posix":
                    work.chmod(0o750)
                config = work / "config.json"
                old_tmp = work / "config.json.tmp"
                old_tmp.write_text("someone else's file")
                token = work / "transit.token"
                invocation = ["setup", "--non-interactive", "--skip-check", "--relay", "cf-proxy",
                              "--worker-url", "https://example.org", "--output"]

                def configure(args, value, expected):
                    result = subprocess.run(
                        [*cmd, *args], cwd=work, timeout=15, encoding="utf-8", capture_output=True,
                        env=dict(os.environ, DRILL_CF_TOKEN=value, DRILL_NO_DEFAULT_CONFIG="1", PYTHONUTF8="1"),
                    )
                    self.assertNotIn(value, result.stdout + result.stderr)
                    self.assertEqual(result.returncode, expected, result.stderr)

                configure([*invocation, config.name], "fixture-first", 0)
                self.assertIn("cf-proxy", json.loads(config.read_bytes())["relays"])
                self.assertNotIn("fixture-first", config.read_text())
                self.assertTrue(old_tmp.is_file())
                self.assertEqual(old_tmp.read_text(), "someone else's file")
                self.assertEqual(token.read_text().strip(), "fixture-first")
                configure([*invocation, "other.json"], "fixture-next", 1)
                self.assertFalse((work / "other.json").exists())
                self.assertEqual(token.read_text().strip(), "fixture-first")
                configure([*invocation, token.name, "--force"], "fixture-next", 1)
                self.assertEqual(token.read_text().strip(), "fixture-first")
                configure([*invocation, config.name, "--force"], "fixture-next", 0)
                self.assertEqual(token.read_text().strip(), "fixture-next")
                template = work / "template.json"
                configure(["init-config", "--output", template.name], "fixture-unused", 0)
                self.assertEqual(template.read_bytes().replace(b"\r\n", b"\n"),
                                 (ROOT / "config.example.json").read_bytes().replace(b"\r\n", b"\n"))
                if os.name == "posix":
                    self.assertEqual(work.stat().st_mode & 0o777, 0o750)
                    for f in (template, config, token):
                        self.assertEqual(f.stat().st_mode & 0o077, 0)
                    link = work / "indirect.json"
                    link.symlink_to(work / "absent")
                    configure(["init-config", "--output", link.name, "--force"], "fixture-unused", 1)
                    configure([*invocation, link.name, "--force"], "fixture-last", 1)
                    self.assertFalse((work / "absent").exists())
                    self.assertEqual(token.read_text().strip(), "fixture-next")

    def test_stage_bundle_preserves_existing_files_and_input(self):
        clients = {"python": [sys.executable, str(ROOT / "scripts" / "drill.py")]}
        if os.environ.get("DRILL_RUST_BIN"):
            clients["rust"] = [str(Path(os.environ["DRILL_RUST_BIN"]).resolve())]
        for name, cmd in clients.items():
            with self.subTest(client=name):
                out = self.root / name
                out.mkdir()
                instructions = out / "RUN_IN_COLAB.md"
                instructions.write_text("custom")
                urls = out / "urls.txt"

                def stage(*args, expected):
                    result = subprocess.run(
                        [*cmd, "stage", "--allow-http", "--rclone-remote", "fixture:data", "--out-dir", str(out), *args],
                        cwd=self.root, timeout=15, encoding="utf-8", capture_output=True,
                        env=dict(os.environ, DRILL_NO_DEFAULT_CONFIG="1", PYTHONUTF8="1"),
                    )
                    self.assertEqual(result.returncode, expected, (result.stdout, result.stderr))
                    self.assertNotIn("Traceback", result.stderr)

                stage("--target", self.url, expected=1)
                self.assertEqual(instructions.read_text(), "custom")
                self.assertFalse(urls.exists())
                stage("--target", self.url, "--force", expected=0)
                self.assertEqual(urls.read_text(), self.url + "\n")
                if os.name == "posix":
                    self.assertEqual(urls.stat().st_mode & 0o077, 0)
                stage("--list", str(urls), "--force", expected=1)
                self.assertEqual(urls.read_text(), self.url + "\n")
                if os.name == "posix":
                    protected = out / "protected"
                    protected.write_text("keep")
                    instructions.unlink()
                    instructions.symlink_to(protected)
                    stage("--target", self.url, "--force", expected=1)
                    self.assertEqual(protected.read_text(), "keep")

    @unittest.skipUnless(shutil.which("rclone") and os.name == "posix", "requires local rclone")
    def test_notebook_recovers_failed_subset_from_remote_manifest(self):
        # Exercise the actual cells and subprocesses. Only Colab's upload/download UI is simulated.
        self.server.single = True
        self.server.unavailable.add("/b.bin")
        stage = ROOT / "relays" / "colab-rclone"
        shutil.copyfile(stage / "drill_stage.py", self.root / "drill_stage.py")
        remote = self.root / "stage remote"
        remote.mkdir()
        cells = json.loads((stage / "drill_stage.ipynb").read_text(encoding="utf-8"))["cells"]
        configure, inputs, run, export = ["".join(c["source"]) for c in cells[2:]]
        run = run.replace('"onedrive:remote-sensing-staging"', json.dumps(f"notefix:{remote}"))
        plan = [{"url": f"{self.base}/{f}.bin", "output_name": f"{f}.dat"} for f in "abc"]
        colab = Mock()
        colab.files.upload.side_effect = [
            {"rclone.conf": b"[notefix]\ntype = local\n"},
            {"plan.json": json.dumps(plan).encode()},
        ]
        ns = {}
        cwd = Path.cwd()
        with patch.dict(sys.modules, {"google.colab": colab}), \
                patch.dict(os.environ, {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}):
            try:
                os.chdir(self.root)
                exec(configure, ns)
                self.addCleanup(ns["auth_area"].cleanup)
                exec(inputs, ns)
                exec(run, ns)
                self.assertEqual(ns["rc"], 1)
                exec(export, ns)
                partial = json.loads((remote / "staged_manifest.json").read_bytes())
                self.assertEqual(partial["incomplete_count"], 1)
                self.assertEqual([x["output_name"] for x in partial["items"]], ["a.dat", "c.dat"])
                self.assertEqual(colab.files.download.call_count, 2)
                failure = ns["failed"].read_bytes()
                ns["manifest"].rename("previous.json")
                colab.files.upload.side_effect = [{"failed_stage.json": failure}]
                self.server.unavailable.clear()
                self.server.paths.clear()
                exec(inputs, ns)
                exec(run, ns)
                self.assertEqual(ns["rc"], 0)
                exec(export, ns)
                self.assertEqual(self.server.paths, ["/b.bin"])
                final = json.loads((remote / "staged_manifest.json").read_bytes())
                self.assertEqual(ns["summary"], final)
                self.assertEqual(final["incomplete_count"], 0)
                self.assertEqual([x["output_name"] for x in final["items"]], ["a.dat", "b.dat", "c.dat"])
                self.assertEqual([bool(x.get("skipped_existing")) for x in final["items"]], [True, False, True])
                self.assertEqual(colab.files.download.call_count, 3)
            finally:
                os.chdir(cwd)

    @unittest.skipUnless(shutil.which("rclone") and os.name == "posix", "requires local rclone")
    def test_generated_stage_to_pull(self):
        self.server.single = True
        digest = hashlib.sha256(PAYLOAD).hexdigest()
        source = self.root / "plan.json"
        source.write_text(json.dumps([{"url": self.url, "output_name": "renamed.bin",
                                       "size": len(PAYLOAD), "sha256": digest}]), encoding="utf-8")
        for engine in ("stdlib", "rust") if "rust" in self.engines else ("stdlib",):
            with self.subTest(engine=engine):
                bundle = self.root / engine
                remote_path = self.root / f"{engine} remote"
                remote = f"drillfix:{remote_path}"
                env = dict(os.environ, DRILL_NO_DEFAULT_CONFIG="1", RCLONE_CONFIG=os.devnull,
                           RCLONE_CONFIG_DRILLFIX_TYPE="local", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
                cmd = ([str(Path(os.environ["DRILL_RUST_BIN"]).resolve())] if engine == "rust"
                       else [sys.executable, str(ROOT / "scripts" / "drill.py")])
                plan = subprocess.run(
                    [*cmd, "stage", "--allow-http", "--list", str(source),
                     "--out-dir", str(bundle), "--rclone-remote", remote],
                    cwd=self.root, env=env, encoding="utf-8", capture_output=True, timeout=15,
                )
                self.assertEqual(plan.returncode, 0, plan.stderr)
                script = Path(json.loads(plan.stdout)["stage_script"])
                self.assertIn("--urls-file stage_plan.json", (bundle / "RUN_IN_COLAB.md").read_text(encoding="utf-8"))
                for step in ("new", "skip", "remote-gone"):
                    if step == "remote-gone":
                        (remote_path / "renamed.bin").unlink()
                    self.server.requests.clear()
                    run = subprocess.run(
                        [sys.executable, str(script), "--urls-file", "stage_plan.json", "--remote", remote,
                         "--skip-existing", "--sync-remote-manifest", "--workers", "2"],
                        cwd=bundle, env=env, encoding="utf-8", capture_output=True, timeout=25,
                    )
                    self.assertEqual(run.returncode, 0, (run.stdout, run.stderr))
                    self.assertEqual(len(self.server.requests), 0 if step == "skip" else 1)
                    self.assertEqual((remote_path / "renamed.bin").read_bytes(), PAYLOAD)
                manifest = remote_path / "staged_manifest.json"
                item = json.loads(manifest.read_text(encoding="utf-8"))["items"][0]
                self.assertEqual((item["sha256"], item["size"]), (digest, len(PAYLOAD)))
                report = self.cli(engine, "--list", manifest, "--out-dir", bundle / "download",
                                  relay="colab-rclone")
                self.assertTrue(report["completed"][0]["expected_sha256_verified"])
                self.assertEqual((bundle / "download/renamed.bin").read_bytes(), PAYLOAD)


if __name__ == "__main__":
    unittest.main()
