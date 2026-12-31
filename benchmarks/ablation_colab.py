#!/usr/bin/env python3
"""Colab / overseas staging ablation script (`relays/colab-rclone/drill_stage.py`).

Modes:
- mock (default): offline local HTTP server + simulated rclone API latency. Compares
  `--workers 1`, `--workers 4`, and `--pack-tar`, plus `--skip-existing`,
  `--sync-remote-manifest`, `--continue-on-error`, and bearer non-leakage.
- real: executes real `drill_stage.py` against a caller-provided rclone remote
  (never hardcodes remotes, tokens, or IPs).
"""
from __future__ import annotations

import argparse
import hashlib
import http.server
import os
import platform
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
STAGE_SCRIPT = REPO_ROOT / "relays" / "colab-rclone" / "drill_stage.py"
if str(REPO_ROOT / "benchmarks") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "benchmarks"))

from common import ThreadedHTTPServer, create_mock_rclone, utc_run_id, write_json_report


def run_mock(*, file_count: int, file_kib: int, latency_ms: int) -> dict[str, Any]:
    fsize = file_kib * 1024
    files = {
        f"s{i:02d}.tif": (hashlib.sha256(f"colab-{i}".encode()).digest() * ((fsize // 32) + 1))[:fsize]
        for i in range(file_count)
    }
    auth_seen: list[str] = []
    lock = threading.Lock()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            return

        def do_GET(self) -> None:
            auth = self.headers.get("Authorization")
            if auth:
                with lock:
                    auth_seen.append(auth)
            name = self.path.lstrip("/")
            if name not in files:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            body = files[name]
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = ThreadedHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"

    results: list[dict[str, Any]] = []
    skip_check: dict[str, Any] = {}
    try:
        with tempfile.TemporaryDirectory(prefix="drill-bench-colab-") as td:
            td_path = Path(td)
            fake_bin = td_path / "bin"
            remote_root = td_path / "remote"
            api_log = td_path / "rclone_api.log"
            create_mock_rclone(fake_bin, remote_root, api_log, latency_ms=latency_ms)

            env = os.environ.copy()
            env["PATH"] = f"{fake_bin}{os.pathsep}{env.get('PATH', '')}"
            env["PYTHONUTF8"] = "1"

            urls_file = td_path / "urls.txt"
            lines = [f"{base}/{k}" for k in files] + [f"{base}/missing_404.tif"]
            urls_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

            secret = "BENCH_DUMMY_BEARER_TOKEN_0000"
            bearer_file = td_path / "bearer.tok"
            bearer_file.write_text(secret + "\n", encoding="utf-8")
            if os.name != "nt":
                os.chmod(bearer_file, 0o600)

            for label, extra in (
                ("individual_w1", ["--workers", "1"]),
                ("individual_w4", ["--workers", "4"]),
                ("pack_tar", ["--pack-tar", "bundle.tar"]),
            ):
                api_log.write_text("", encoding="utf-8")
                run_dir = td_path / label
                run_dir.mkdir()
                manifest_out = run_dir / "staged_manifest.json"
                failed_out = run_dir / "failed_stage.json"
                cmd = [
                    sys.executable,
                    str(STAGE_SCRIPT),
                    "--urls-file",
                    str(urls_file),
                    "--remote",
                    f"mock:{label}",
                    "--manifest-out",
                    str(manifest_out),
                    "--failed-out",
                    str(failed_out),
                    "--bearer-file",
                    str(bearer_file),
                    "--continue-on-error",
                    "--sync-remote-manifest",
                ] + extra
                t0 = time.monotonic()
                proc = subprocess.run(cmd, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
                wall = round(time.monotonic() - t0, 3)
                api_calls = [ln for ln in api_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
                failed_text = failed_out.read_text(encoding="utf-8") if failed_out.is_file() else ""
                leaked = (secret in proc.stdout) or (secret in proc.stderr) or (secret in failed_text)
                ok = (proc.returncode == 1) and manifest_out.is_file() and failed_out.is_file() and (not leaked)
                results.append(
                    {
                        "mode": label,
                        "ok": ok,
                        "rc": proc.returncode,
                        "wall_seconds": wall,
                        "api_call_count": len(api_calls),
                        "manifest_ok": manifest_out.is_file(),
                        "failed_recorded": failed_out.is_file(),
                        "secret_leaked": leaked,
                    }
                )

            # Verify --skip-existing re-run skips all already-staged items
            api_log.write_text("", encoding="utf-8")
            urls_ok = td_path / "urls_ok.txt"
            urls_ok.write_text("\n".join(f"{base}/{k}" for k in files) + "\n", encoding="utf-8")
            manifest_skip = td_path / "individual_w1" / "staged_manifest.json"
            proc_skip = subprocess.run(
                [
                    sys.executable,
                    str(STAGE_SCRIPT),
                    "--urls-file",
                    str(urls_ok),
                    "--remote",
                    "mock:individual_w1",
                    "--manifest-out",
                    str(manifest_skip),
                    "--skip-existing",
                    "--sync-remote-manifest",
                ],
                env=env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=60,
            )
            skip_calls = [ln for ln in api_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
            skipped_count = proc_skip.stdout.count("[skip]")
            verified_count = proc_skip.stdout.count("remote-sha256")
            skip_check = {
                "ok": proc_skip.returncode == 0 and skipped_count == verified_count == file_count,
                "rc": proc_skip.returncode,
                "api_call_count": len(skip_calls),
                "skipped_count": skipped_count,
                "remote_sha256_count": verified_count,
            }
    finally:
        srv.shutdown()
        srv.server_close()

    all_ok = all(r["ok"] for r in results) and bool(skip_check.get("ok")) and len(auth_seen) > 0
    return {
        "suite": "colab",
        "mode": "mock",
        "run_id": utc_run_id(),
        "platform": platform.system(),
        "file_count": file_count,
        "file_kib": file_kib,
        "mock_latency_ms": latency_ms,
        "auth_header_received": len(auth_seen) > 0,
        "results": results,
        "skip_existing": skip_check,
        "all_ok": all_ok,
    }


def run_real(*, real_remote: str, urls_file: Path, workers: int, pack_tar: str | None, cleanup_remote: bool) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="drill-bench-colab-real-") as td:
        manifest_out = Path(td) / "staged_manifest.json"
        cmd = [
            sys.executable,
            str(STAGE_SCRIPT),
            "--urls-file",
            str(urls_file),
            "--remote",
            real_remote,
            "--manifest-out",
            str(manifest_out),
            "--workers",
            str(workers),
            "--sync-remote-manifest",
            "--continue-on-error",
        ]
        if pack_tar:
            cmd += ["--pack-tar", pack_tar]
        t0 = time.monotonic()
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1800)
        wall = round(time.monotonic() - t0, 3)
        if cleanup_remote:
            subprocess.run(["rclone", "purge", real_remote], capture_output=True, text=True, timeout=120)
        return {
            "suite": "colab",
            "mode": "real",
            "run_id": utc_run_id(),
            "platform": platform.system(),
            "workers": workers,
            "pack_tar": pack_tar,
            "rc": proc.returncode,
            "wall_seconds": wall,
            "manifest_exists": manifest_out.is_file(),
            "all_ok": proc.returncode == 0 and manifest_out.is_file(),
            "stderr_tail": proc.stderr[-500:] if proc.returncode != 0 else "",
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("mock", "real"), default="mock")
    parser.add_argument("--file-count", type=int, default=12)
    parser.add_argument("--file-kib", type=int, default=64)
    parser.add_argument("--mock-latency-ms", type=int, default=50)
    parser.add_argument("--real-remote", default=None, help="Real rclone remote:dir for --mode real")
    parser.add_argument("--urls-file", type=Path, default=None, help="URLs/manifest file for --mode real")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--pack-tar", default=None)
    parser.add_argument("--cleanup-remote", action="store_true", help="Purge --real-remote after real benchmark")
    parser.add_argument("--output", default=None, help="JSON output file path, or '-' for stdout")
    args = parser.parse_args(argv)

    if args.mode == "real":
        if not args.real_remote or not args.urls_file:
            parser.error("--mode real requires --real-remote and --urls-file")
        report = run_real(
            real_remote=args.real_remote,
            urls_file=args.urls_file,
            workers=args.workers,
            pack_tar=args.pack_tar,
            cleanup_remote=args.cleanup_remote,
        )
    else:
        report = run_mock(
            file_count=args.file_count,
            file_kib=args.file_kib,
            latency_ms=args.mock_latency_ms,
        )

    write_json_report(args.output, report)
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
