#!/usr/bin/env python3
"""Offline deterministic engine ablation suite (E1-E4) for drill-bit.

Tests:
- E1: storage_mode `parts` vs `direct` (peak temp disk ratio, timings, SHA-256)
- E2: cross-engine checkpoint resume (python <-> rust) & legacy v0.2 `parts` resume
- E3: intra-chunk Range resume wire bytes (parts vs direct), rogue 200/Content-Range guard, edge failover
- E4: batch `--file-concurrency` (1 vs 4), `--skip-existing`, `failed_manifest.json`,
      302 redirect parity, `--edge-race` pure JSON stdout, and `_ProgressTracker.sub_bytes` rollback
"""
from __future__ import annotations

import argparse
import hashlib
import http.server
import json
import os
import platform
import re
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "benchmarks") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "benchmarks"))

from common import (
    ThreadedHTTPServer,
    find_rust_binary,
    make_deterministic_payload,
    parse_json_output,
    resolve_runners,
    run_cli,
    runner_cmd,
    sha256_bytes,
    utc_run_id,
    write_json_report,
)
from drill_bit.client import HttpClient, _ProgressTracker


def run_e1_storage_mode(runners: list[str], *, size_mib: int, chunk_mib: int) -> dict[str, Any]:
    size = size_mib * 1024 * 1024
    payload = make_deterministic_payload(size)
    expected_sha = sha256_bytes(payload)

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            return

        def do_GET(self) -> None:
            rng = self.headers.get("Range")
            if rng:
                m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
                if not m:
                    self.send_response(416)
                    self.end_headers()
                    return
                s, e = int(m.group(1)), min(int(m.group(2)), size - 1)
                chunk = payload[s : e + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {s}-{e}/{size}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                off = 0
                while off < len(chunk):
                    self.wfile.write(chunk[off : off + 262144])
                    off += 262144
                    time.sleep(0.002)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(size))
            self.end_headers()
            self.wfile.write(payload)

    srv = ThreadedHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_address[1]}/payload.bin"

    results: list[dict[str, Any]] = []
    try:
        for runner in runners:
            base_cmd, eng_args = runner_cmd(runner)
            for mode in ("parts", "direct"):
                with tempfile.TemporaryDirectory(prefix=f"drill-e1-{runner}-{mode}-") as td:
                    td_path = Path(td)
                    out = td_path / "payload.bin"
                    cmd = (
                        base_cmd
                        + ["pull", "--relay", "direct", "--allow-http"]
                        + eng_args
                        + [
                            "--chunk-mib",
                            str(chunk_mib),
                            "--concurrency",
                            "4",
                            "--storage-mode",
                            mode,
                            "--target",
                            url,
                            "--output",
                            str(out),
                        ]
                    )
                    rc, so, se, wall, peak = run_cli(cmd, sample_dir=td_path, timeout=120)
                    ok_json, data = parse_json_output(so)
                    sha_ok = ok_json and data.get("sha256") == expected_sha and out.is_file()
                    timings = data.get("timings", {}) if ok_json else {}
                    results.append(
                        {
                            "runner": runner,
                            "storage_mode": mode,
                            "rc": rc,
                            "ok": rc == 0 and sha_ok,
                            "sha_ok": sha_ok,
                            "peak_disk_mib": round(peak / 1_048_576, 2),
                            "peak_ratio": round(peak / size, 2),
                            "wall_seconds": wall,
                            "download_seconds": timings.get("download_seconds"),
                            "merge_verify_seconds": timings.get("merge_verify_seconds"),
                            "error": "" if (rc == 0 and sha_ok) else (se[-300:] or str(data)),
                        }
                    )
    finally:
        srv.shutdown()
        srv.server_close()
    return {"size_mib": size_mib, "chunk_mib": chunk_mib, "results": results}


def run_e2_cross_resume(runners: list[str]) -> dict[str, Any]:
    size = 8 * 1024 * 1024
    chunk_mib = 2
    chunk_bytes = chunk_mib * 1024 * 1024
    payload = make_deterministic_payload(size)
    expected_sha = sha256_bytes(payload)
    ctrl: dict[str, Any] = {"fail_after_2": True, "seen_starts": [], "served_ok": 0}
    lock = threading.Lock()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            return

        def do_GET(self) -> None:
            rng = self.headers.get("Range")
            m = re.match(r"^bytes=(\d+)-(\d+)$", rng or "")
            if not m:
                self.send_response(416)
                self.end_headers()
                return
            s, e = int(m.group(1)), min(int(m.group(2)), size - 1)
            if s == 0 and e == 0:
                self.send_response(206)
                self.send_header("Content-Range", f"bytes 0-0/{size}")
                self.send_header("Content-Length", "1")
                self.end_headers()
                self.wfile.write(payload[:1])
                return
            with lock:
                should_403 = ctrl["fail_after_2"] and ctrl["served_ok"] >= 2
                if not should_403:
                    ctrl["seen_starts"].append(s)
                    ctrl["served_ok"] += 1
            if should_403:
                self.send_response(403)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            chunk = payload[s : e + 1]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {s}-{e}/{size}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()
            self.wfile.write(chunk)

    srv = ThreadedHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_address[1]}/resume8.bin"

    cases: list[dict[str, Any]] = []
    py_runner = "python-curl" if "python-curl" in runners else "python-stdlib"
    try:
        pairs: list[tuple[str, str]] = []
        if "rust" in runners and py_runner in runners:
            pairs = [(py_runner, "rust"), ("rust", py_runner)]
        for first, second in pairs:
            c1, a1 = runner_cmd(first)
            c2, a2 = runner_cmd(second)
            with tempfile.TemporaryDirectory(prefix=f"drill-e2-{first}-{second}-") as td:
                out = Path(td) / "resume8.bin"
                with lock:
                    ctrl["fail_after_2"] = True
                    ctrl["seen_starts"] = []
                    ctrl["served_ok"] = 0
                rc1, _so1, _se1, _w1, _p1 = run_cli(
                    c1
                    + ["pull", "--relay", "direct", "--allow-http"]
                    + a1
                    + ["--chunk-mib", str(chunk_mib), "--concurrency", "1", "--retries", "0", "--storage-mode", "direct", "--target", url, "--output", str(out)]
                )
                with lock:
                    ctrl["fail_after_2"] = False
                    ctrl["seen_starts"] = []
                rc2, so2, se2, _w2, _p2 = run_cli(
                    c2
                    + ["pull", "--relay", "direct", "--allow-http"]
                    + a2
                    + ["--chunk-mib", str(chunk_mib), "--concurrency", "1", "--retries", "0", "--storage-mode", "auto", "--target", url, "--output", str(out)]
                )
                ok_json, data = parse_json_output(so2)
                sha_ok = ok_json and data.get("sha256") == expected_sha
                resumed_bytes = int(data.get("resumed_bytes") or 0) if ok_json else 0
                cases.append(
                    {
                        "case": f"{first}->{second}",
                        "ok": rc1 != 0 and rc2 == 0 and sha_ok and resumed_bytes == 2 * chunk_bytes,
                        "phase1_rc": rc1,
                        "phase2_rc": rc2,
                        "sha_ok": sha_ok,
                        "storage_mode": data.get("storage_mode") if ok_json else None,
                        "resumed_bytes": resumed_bytes,
                        "error": "" if (rc2 == 0 and sha_ok) else (se2[-300:] or str(data)),
                    }
                )

        # Legacy v0.2 parts checkpoint resume
        part0 = payload[:chunk_bytes]
        part0_sha = sha256_bytes(part0)
        legacy_targets = [r for r in (py_runner, "rust") if r in runners]
        for runner in legacy_targets:
            base_cmd, eng_args = runner_cmd(runner)
            with tempfile.TemporaryDirectory(prefix=f"drill-e2-legacy-{runner}-") as td:
                out = Path(td) / "legacy.bin"
                folder = Path(td) / ".legacy.bin.drill-parts"
                folder.mkdir(mode=0o700)
                (folder / "000000.part").write_bytes(part0)
                legacy_state = {
                    "version": 1,
                    "identity": {"relay": "direct", "url": url, "size": size},
                    "size": size,
                    "chunk_bytes": chunk_bytes,
                    "completed": {"0": {"bytes": len(part0), "sha256": part0_sha}},
                }
                (folder / "state.json").write_text(json.dumps(legacy_state), encoding="utf-8")
                with lock:
                    ctrl["fail_after_2"] = False
                    ctrl["seen_starts"] = []
                rc, so, se, _w, _p = run_cli(
                    base_cmd
                    + ["pull", "--relay", "direct", "--allow-http"]
                    + eng_args
                    + ["--chunk-mib", str(chunk_mib), "--concurrency", "1", "--retries", "0", "--storage-mode", "auto", "--target", url, "--output", str(out)]
                )
                ok_json, data = parse_json_output(so)
                with lock:
                    seen_starts = list(ctrl["seen_starts"])
                sha_ok = ok_json and data.get("sha256") == expected_sha
                cases.append(
                    {
                        "case": f"legacy-v02->{runner}",
                        "ok": rc == 0 and sha_ok and data.get("storage_mode") == "parts" and (0 not in seen_starts),
                        "rc": rc,
                        "sha_ok": sha_ok,
                        "storage_mode": data.get("storage_mode") if ok_json else None,
                        "resumed_bytes": data.get("resumed_bytes") if ok_json else None,
                        "part0_refetched": 0 in seen_starts,
                        "error": "" if (rc == 0 and sha_ok) else (se[-300:] or str(data)),
                    }
                )
    finally:
        srv.shutdown()
        srv.server_close()
    return {"results": cases}


def run_e3_intra_chunk_and_failover(runners: list[str]) -> dict[str, Any]:
    size = 4 * 1024 * 1024
    chunk_bytes = 2 * 1024 * 1024
    cut = int(chunk_bytes * 0.4)
    payload = make_deterministic_payload(size)
    expected_sha = sha256_bytes(payload)

    ctrl: dict[str, Any] = {"dropped": set(), "wire_bytes": 0, "rogue_mode": None}
    lock = threading.Lock()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            return

        def do_GET(self) -> None:
            rng = self.headers.get("Range") or ""
            m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
            if not m:
                self.send_response(416)
                self.end_headers()
                return
            s, e = int(m.group(1)), min(int(m.group(2)), size - 1)
            if s == 0 and e == 0:
                self.send_response(206)
                self.send_header("Content-Range", f"bytes 0-0/{size}")
                self.send_header("Content-Length", "1")
                self.end_headers()
                self.wfile.write(payload[:1])
                return
            with lock:
                rm = ctrl["rogue_mode"]
                if rm == "200" and s > 0:
                    ctrl["rogue_mode"] = None
                    body = b"BAD_200_BODY" * 100
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    try:
                        self.wfile.write(body)
                    except OSError:
                        pass
                    return
                if rm == "bad_cr" and s > 0:
                    ctrl["rogue_mode"] = None
                    body = payload[s : e + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes 0-{len(body)-1}/{size}")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    try:
                        self.wfile.write(body)
                    except OSError:
                        pass
                    return
                should_drop = (s in (0, chunk_bytes)) and (s not in ctrl["dropped"])
                if should_drop:
                    ctrl["dropped"].add(s)
            chunk = payload[s : e + 1]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {s}-{e}/{size}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()
            if should_drop:
                part = chunk[:cut]
                self.wfile.write(part)
                self.wfile.flush()
                with lock:
                    ctrl["wire_bytes"] += len(part)
                self.close_connection = True
                return
            self.wfile.write(chunk)
            with lock:
                ctrl["wire_bytes"] += len(chunk)

    srv = ThreadedHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_address[1]}/intra4.bin"

    results: list[dict[str, Any]] = []
    guards: list[dict[str, Any]] = []
    try:
        for runner in runners:
            base_cmd, eng_args = runner_cmd(runner)
            for mode in ("parts", "direct"):
                with lock:
                    ctrl["dropped"] = set()
                    ctrl["wire_bytes"] = 0
                    ctrl["rogue_mode"] = None
                with tempfile.TemporaryDirectory(prefix=f"drill-e3-{runner}-{mode}-") as td:
                    out = Path(td) / "intra4.bin"
                    rc, so, se, _wall, _ = run_cli(
                        base_cmd
                        + ["pull", "--relay", "direct", "--allow-http"]
                        + eng_args
                        + ["--chunk-mib", "2", "--concurrency", "1", "--retries", "2", "--storage-mode", mode, "--target", url, "--output", str(out)]
                    )
                    ok_json, data = parse_json_output(so)
                    with lock:
                        wb = ctrl["wire_bytes"]
                    sha_ok = ok_json and data.get("sha256") == expected_sha
                    results.append(
                        {
                            "runner": runner,
                            "storage_mode": mode,
                            "ok": rc == 0 and sha_ok,
                            "rc": rc,
                            "sha_ok": sha_ok,
                            "wire_bytes": wb,
                            "wire_pct": round(wb / size * 100, 1),
                            "error": "" if (rc == 0 and sha_ok) else (se[-300:] or str(data)),
                        }
                    )

        for rogue in ("200", "bad_cr"):
            for runner in runners:
                base_cmd, eng_args = runner_cmd(runner)
                with lock:
                    ctrl["dropped"] = set()
                    ctrl["wire_bytes"] = 0
                    ctrl["rogue_mode"] = rogue
                with tempfile.TemporaryDirectory(prefix=f"drill-e3-guard-{rogue}-{runner}-") as td:
                    out = Path(td) / "intra4.bin"
                    rc, _so, se, _w, _ = run_cli(
                        base_cmd
                        + ["pull", "--relay", "direct", "--allow-http"]
                        + eng_args
                        + ["--chunk-mib", "2", "--concurrency", "1", "--retries", "2", "--storage-mode", "direct", "--target", url, "--output", str(out)]
                    )
                    corrupt = out.is_file() and hashlib.sha256(out.read_bytes()).hexdigest() != expected_sha
                    guards.append(
                        {
                            "rogue": rogue,
                            "runner": runner,
                            "ok": (not corrupt) and (rc != 0 or out.is_file()),
                            "rc": rc,
                            "file_corrupt": corrupt,
                            "error_tail": se.strip().splitlines()[-1] if se.strip() else "",
                        }
                    )
    finally:
        srv.shutdown()
        srv.server_close()

    # Edge failover single-step rotation check using RFC 5737 TEST-NET addresses
    hc = HttpClient(edge_ips=["192.0.2.1", "198.51.100.1", "203.0.113.1"], engine="stdlib")
    r1 = hc.rotate_edge_ip("192.0.2.1")
    r2 = hc.rotate_edge_ip("192.0.2.1")
    failover = {
        "ok": r1 == "198.51.100.1" and r2 is None and hc.current_edge_ip() == "198.51.100.1",
        "first_rotation": r1,
        "duplicate_report_ignored": r2 is None,
        "active_after": hc.current_edge_ip(),
    }
    return {"results": results, "guards": guards, "failover": failover}


def run_e4_batch_redirect_and_stdout(runners: list[str]) -> dict[str, Any]:
    fsize = 512 * 1024
    files = {f"f{i}.bin": hashlib.sha256(f"seed-{i}".encode()).digest() * (fsize // 32) for i in range(8)}
    payload_r = make_deterministic_payload(256 * 1024)
    payload_r_sha = sha256_bytes(payload_r)

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            return

        def do_GET(self) -> None:
            if self.path == "/health":
                body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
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
                self.send_header("Content-Range", f"bytes 0-0/{len(payload_r)}")
                self.send_header("Content-Length", "1")
                self.end_headers()
                self.wfile.write(payload_r[:1])
                return
            if self.path == "/redir302.bin":
                self.send_response(302)
                self.send_header("Location", "/final_target.bin")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if self.path == "/final_target.bin":
                body = payload_r
                rng = self.headers.get("Range")
                if rng:
                    m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
                    if m:
                        s, e = int(m.group(1)), min(int(m.group(2)), len(body) - 1)
                        chunk = body[s : e + 1]
                        self.send_response(206)
                        self.send_header("Content-Range", f"bytes {s}-{e}/{len(body)}")
                        self.send_header("Content-Length", str(len(chunk)))
                        self.end_headers()
                        self.wfile.write(chunk)
                        return
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            name = self.path.lstrip("/")
            if name not in files:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            time.sleep(0.08)
            body = files[name]
            rng = self.headers.get("Range")
            if rng:
                m = re.match(r"^bytes=(\d+)-(\d+)$", rng)
                if m:
                    s, e = int(m.group(1)), min(int(m.group(2)), len(body) - 1)
                    chunk = body[s : e + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {s}-{e}/{len(body)}")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.end_headers()
                    self.wfile.write(chunk)
                    return
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = ThreadedHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    port = srv.server_address[1]
    base = f"http://127.0.0.1:{port}"
    base_host = f"http://localhost:{port}"

    batch_results: list[dict[str, Any]] = []
    edge_stdout_results: list[dict[str, Any]] = []
    redir_results: list[dict[str, Any]] = []
    try:
        batch_runners = [r for r in ("python-curl", "rust") if r in runners] or runners[:1]
        for runner in batch_runners:
            base_cmd, eng_args = runner_cmd(runner)
            for fc in (1, 4):
                with tempfile.TemporaryDirectory(prefix=f"drill-e4-{runner}-fc{fc}-") as td:
                    td_path = Path(td)
                    manifest = td_path / "list.json"
                    items = [
                        {"url": f"{base}/{k}", "output_name": k, "size": len(v), "sha256": sha256_bytes(v)}
                        for k, v in files.items()
                    ]
                    items.append({"url": f"{base}/missing404.bin", "output_name": "missing404.bin"})
                    manifest.write_text(json.dumps({"items": items}), encoding="utf-8")
                    out_dir = td_path / "dl"
                    cmd = (
                        base_cmd
                        + ["pull", "--relay", "direct", "--allow-http"]
                        + eng_args
                        + [
                            "--list",
                            str(manifest),
                            "--out-dir",
                            str(out_dir),
                            "--concurrency",
                            "4",
                            "--file-concurrency",
                            str(fc),
                            "--retries",
                            "0",
                            "--continue-on-error",
                        ]
                    )
                    rc, so, _se, wall, _ = run_cli(cmd)
                    ok_json, data = parse_json_output(so)
                    fm_path = out_dir / "failed_manifest.json"
                    fm_ok = False
                    if fm_path.is_file():
                        fm_data = json.loads(fm_path.read_text(encoding="utf-8"))
                        fm_ok = (
                            len(fm_data.get("items", [])) == 1
                            and fm_data["items"][0]["output_name"] == "missing404.bin"
                        )
                    rc2, so2, _se2, _w2, _ = run_cli(cmd + ["--skip-existing"])
                    ok_json2, data2 = parse_json_output(so2)
                    completed = len(data.get("completed", [])) if ok_json else 0
                    failed = len(data.get("failed", [])) if ok_json else 0
                    skipped_rerun = len(data2.get("skipped", [])) if ok_json2 else 0
                    batch_results.append(
                        {
                            "runner": runner,
                            "file_concurrency": fc,
                            "ok": rc == 1 and ok_json and completed == 8 and failed == 1 and fm_ok and skipped_rerun == 8,
                            "completed": completed,
                            "failed": failed,
                            "wall_seconds": wall,
                            "failed_manifest_ok": fm_ok,
                            "skipped_on_rerun": skipped_rerun,
                            "skip_existing_rc": rc2,
                        }
                    )

        # Edge-race stdout JSON cleanliness check
        with tempfile.TemporaryDirectory(prefix="drill-e4-edge-") as td:
            tok = Path(td) / "tok"
            tok.write_text("dummy-token\n", encoding="utf-8")
            if os.name != "nt":
                os.chmod(tok, 0o600)
            cands = Path(td) / "cands.txt"
            cands.write_text("127.0.0.1\n", encoding="utf-8")
            for runner in batch_runners:
                base_cmd, eng_args = runner_cmd(runner)
                cmd = (
                    base_cmd
                    + ["probe", "--relay", "cf-proxy", "--worker-url", base_host, "--cf-token-file", str(tok)]
                    + eng_args
                    + [
                        "--edge-race",
                        "--edge-candidates-file",
                        str(cands),
                        "--edge-speed-bytes",
                        "65536",
                        "--allow-http",
                        "--target",
                        "http://example.invalid/test.bin",
                    ]
                )
                rc, so, se, _w, _ = run_cli(cmd)
                ok_json, _ = parse_json_output(so)
                banner_in_out = "edge-race 选中入口 IP" in so
                banner_in_err = "edge-race 选中入口 IP" in se
                edge_stdout_results.append(
                    {
                        "runner": runner,
                        "ok": rc == 0 and ok_json and (not banner_in_out) and banner_in_err,
                        "rc": rc,
                        "stdout_json_ok": ok_json,
                        "banner_in_stdout": banner_in_out,
                        "banner_in_stderr": banner_in_err,
                    }
                )

        # 302 redirect parity across all runners
        for runner in runners:
            base_cmd, eng_args = runner_cmd(runner)
            with tempfile.TemporaryDirectory(prefix=f"drill-e4-302-{runner}-") as td:
                out = Path(td) / "redir.bin"
                cmd = (
                    base_cmd
                    + ["pull", "--relay", "direct", "--allow-http"]
                    + eng_args
                    + ["--chunk-mib", "1", "--concurrency", "1", "--retries", "0", "--target", f"{base}/redir302.bin", "--output", str(out)]
                )
                rc, so, se, _w, _ = run_cli(cmd)
                ok_json, data = parse_json_output(so)
                sha_ok = ok_json and data.get("sha256") == payload_r_sha
                redir_results.append(
                    {
                        "runner": runner,
                        "ok": rc == 0 and sha_ok,
                        "rc": rc,
                        "sha_ok": sha_ok,
                        "error": "" if (rc == 0 and sha_ok) else (se.strip().splitlines()[-1] if se.strip() else str(data)),
                    }
                )
    finally:
        srv.shutdown()
        srv.server_close()

    # _ProgressTracker.sub_bytes rollback check
    tracker = _ProgressTracker(total_size=10_000, total_parts=2, initial_done_bytes=0, initial_done_parts=0, enabled=False)
    tracker.add_bytes(1000)
    has_sub = hasattr(tracker, "sub_bytes")
    if has_sub:
        tracker.sub_bytes(400)
    else:
        tracker.add_bytes(-400)
    tracker_check = {
        "has_sub_bytes": has_sub,
        "live_bytes_after_rollback": tracker.live_bytes,
        "expected": 600,
        "ok": has_sub and tracker.live_bytes == 600,
    }
    return {
        "batch": batch_results,
        "edge_race_stdout": edge_stdout_results,
        "redirect_302": redir_results,
        "progress_rollback": tracker_check,
    }


def _all_ok(report: dict[str, Any]) -> bool:
    checks: list[bool] = []
    for item in report["E1_storage_mode"]["results"]:
        checks.append(bool(item["ok"]))
    for item in report["E2_cross_resume"]["results"]:
        checks.append(bool(item["ok"]))
    for item in report["E3_intra_chunk"]["results"]:
        checks.append(bool(item["ok"]))
    for item in report["E3_intra_chunk"]["guards"]:
        checks.append(bool(item["ok"]))
    checks.append(bool(report["E3_intra_chunk"]["failover"]["ok"]))
    for item in report["E4_batch_redirect_stdout"]["batch"]:
        checks.append(bool(item["ok"]))
    for item in report["E4_batch_redirect_stdout"]["edge_race_stdout"]:
        checks.append(bool(item["ok"]))
    for item in report["E4_batch_redirect_stdout"]["redirect_302"]:
        checks.append(bool(item["ok"]))
    checks.append(bool(report["E4_batch_redirect_stdout"]["progress_rollback"]["ok"]))
    return all(checks)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size-mib", type=int, default=32)
    parser.add_argument("--chunk-mib", type=int, default=8)
    parser.add_argument("--quick", action="store_true", help="Fast smoke preset (8 MiB / 2 MiB chunks)")
    parser.add_argument("--runners", default=None, help="Comma-separated: rust,python-curl,python-stdlib")
    parser.add_argument("--output", default=None, help="JSON output file path, or '-' for stdout")
    args = parser.parse_args(argv)

    size_mib = 8 if args.quick else args.size_mib
    chunk_mib = 2 if args.quick else args.chunk_mib
    runners = resolve_runners(args.runners)
    if not runners:
        print("No usable runners found.", file=sys.stderr)
        return 2

    print(f"[engine] platform={platform.system()} runners={runners} size={size_mib}MiB chunk={chunk_mib}MiB", file=sys.stderr, flush=True)
    report: dict[str, Any] = {
        "suite": "engine",
        "run_id": utc_run_id(),
        "platform": platform.system(),
        "runners": runners,
        "rust_binary_present": find_rust_binary() is not None,
    }
    report["E1_storage_mode"] = run_e1_storage_mode(runners, size_mib=size_mib, chunk_mib=chunk_mib)
    report["E2_cross_resume"] = run_e2_cross_resume(runners)
    report["E3_intra_chunk"] = run_e3_intra_chunk_and_failover(runners)
    report["E4_batch_redirect_stdout"] = run_e4_batch_redirect_and_stdout(runners)
    report["all_ok"] = _all_ok(report)

    write_json_report(args.output, report)
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
