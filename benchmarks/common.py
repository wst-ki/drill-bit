"""Shared helpers for drill-bit modular public ablation benchmarks (Python 3.9+ stdlib only)."""
from __future__ import annotations

import hashlib
import http.server
import json
import os
import re
import shutil
import socketserver
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

REPO_ROOT = Path(__file__).resolve().parents[1]

HOME_PATH_RE = re.compile(
    r"(?:/Users/[A-Za-z0-9._-]+/|/home/[A-Za-z0-9._-]+/|[A-Za-z]:\\Users\\[A-Za-z0-9._-]+\\)"
)
IPV4_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
LOOPBACK_IPS = {"127.0.0.1", "0.0.0.0"}


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def utc_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def make_deterministic_payload(size: int, *, seed_offset: int = 19) -> bytes:
    """Create a deterministic byte buffer of exact length without random dependencies."""
    seed = bytes((i * 73 + seed_offset) % 256 for i in range(65536))
    full, rem = divmod(size, len(seed))
    return seed * full + seed[:rem]


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def find_rust_binary() -> str | None:
    """Locate the native Rust `drill` binary without assuming a host-specific path."""
    env_bin = os.environ.get("DRILL_RUST_BIN")
    if env_bin:
        p = Path(env_bin).expanduser()
        if p.is_file():
            return str(p)
    exe = "drill.exe" if os.name == "nt" else "drill"
    for cand in (
        REPO_ROOT / "rust" / "target" / "release" / exe,
        REPO_ROOT / "rust" / "target" / "debug" / exe,
    ):
        if cand.is_file():
            return str(cand)
    which = shutil.which("drill")
    if which:
        return which
    fallback = Path.home() / ".local" / "bin" / exe
    if fallback.is_file():
        return str(fallback)
    return None


def python_cli_cmd() -> list[str]:
    """Always invoke the repo's Python CLI via sys.executable (works without `uv` or __main__.py)."""
    return [sys.executable, "-c", "import sys; from drill_bit.cli import main; raise SystemExit(main())"]


def resolve_runners(requested: str | None = None) -> list[str]:
    """Resolve requested comma-separated runners, auto-detecting available engines."""
    allowed = ("rust", "python-curl", "python-stdlib")
    rust_bin = find_rust_binary()
    has_curl = shutil.which("curl") is not None
    if requested:
        items = [x.strip() for x in requested.split(",") if x.strip()]
        bad = [x for x in items if x not in allowed]
        if bad:
            raise ValueError(f"Unsupported runner(s): {', '.join(bad)}; choose from {', '.join(allowed)}")
        out: list[str] = []
        for item in items:
            if item == "rust" and not rust_bin:
                print("[warn] rust binary not found; skipping runner 'rust'", file=sys.stderr, flush=True)
                continue
            if item == "python-curl" and not has_curl:
                print("[warn] curl not found; skipping runner 'python-curl'", file=sys.stderr, flush=True)
                continue
            out.append(item)
        return out
    out = []
    if rust_bin:
        out.append("rust")
    if has_curl:
        out.append("python-curl")
    out.append("python-stdlib")
    return out


def runner_cmd(runner: str) -> tuple[list[str], list[str]]:
    """Return (base_cmd, engine_args) for a runner identifier."""
    if runner == "rust":
        rb = find_rust_binary()
        if not rb:
            raise RuntimeError("Rust drill binary not found")
        return [rb], []
    if runner == "python-curl":
        return python_cli_cmd(), ["--engine", "curl"]
    if runner == "python-stdlib":
        return python_cli_cmd(), ["--engine", "stdlib"]
    raise ValueError(f"Unknown runner: {runner}")


def dir_size_bytes(root: Path) -> int:
    total = 0
    try:
        for entry in root.rglob("*"):
            try:
                if entry.is_file() and not entry.is_symlink():
                    total += entry.stat().st_size
            except OSError:
                pass
    except OSError:
        pass
    return total


def run_cli(
    cmd: list[str],
    *,
    env_extra: dict[str, str] | None = None,
    timeout: int = 120,
    sample_dir: Path | None = None,
    cwd: Path | None = None,
) -> tuple[int, str, str, float, int]:
    """Run a CLI subprocess with DRILL_NO_DEFAULT_CONFIG=1 and optional 20ms disk-peak sampling."""
    env = os.environ.copy()
    env["DRILL_NO_DEFAULT_CONFIG"] = "1"
    env["PYTHONUTF8"] = "1"
    if env_extra:
        env.update(env_extra)
    peak = 0
    stop = threading.Event()

    def _sampler() -> None:
        nonlocal peak
        assert sample_dir is not None
        while not stop.is_set():
            cur = dir_size_bytes(sample_dir)
            if cur > peak:
                peak = cur
            time.sleep(0.02)

    sampler_thread: threading.Thread | None = None
    if sample_dir is not None:
        sampler_thread = threading.Thread(target=_sampler, daemon=True)
        sampler_thread.start()

    t0 = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd or REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        elapsed = time.monotonic() - t0
    finally:
        stop.set()
        if sampler_thread is not None:
            sampler_thread.join(timeout=2)
        if sample_dir is not None:
            cur = dir_size_bytes(sample_dir)
            if cur > peak:
                peak = cur
    return proc.returncode, proc.stdout, proc.stderr, round(elapsed, 3), peak


def parse_json_output(text: str) -> tuple[bool, Any]:
    try:
        return True, json.loads(text)
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc} | head={text[:200]!r}"


def load_profile(path: Path | None) -> dict[str, Any]:
    """Load optional local benchmark profile JSON (never committed to git)."""
    candidate = path
    if candidate is None:
        env_p = os.environ.get("DRILL_BENCH_PROFILE")
        if env_p:
            candidate = Path(env_p).expanduser()
    if candidate is None:
        return {}
    p = candidate.expanduser()
    if not p.is_file():
        raise FileNotFoundError(f"Benchmark profile not found: {p}")
    data = json.loads(p.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Benchmark profile must be a JSON object")
    return data


def default_output_dir(tag: str | None = None) -> Path:
    suffix = f"-{tag}" if tag else ""
    return REPO_ROOT / "outputs" / "ablation" / f"{utc_run_id()}{suffix}"


def write_json_report(output: str | None, data: dict[str, Any]) -> None:
    """Write JSON report to a file path, or stdout when output is '-' or None."""
    payload = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    if not output or output == "-":
        sys.stdout.write(payload)
        sys.stdout.flush()
        return
    dest = Path(output).expanduser()
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(payload, encoding="utf-8")
    print(f"[saved] {dest}", file=sys.stderr, flush=True)


def sanitize_text(
    text: str,
    *,
    extra_terms: Iterable[str] = (),
    redact_ips: bool = True,
) -> str:
    """Redact host home paths, non-loopback IPv4 literals, and caller-supplied sensitive terms."""
    out = HOME_PATH_RE.sub("<HOME>/", text)
    if redact_ips:
        def _mask_ip(match: re.Match[str]) -> str:
            ip = match.group(0)
            return ip if ip in LOOPBACK_IPS else "<REDACTED_IP>"
        out = IPV4_RE.sub(_mask_ip, out)
    for term in extra_terms:
        cleaned = term.strip()
        if cleaned:
            out = out.replace(cleaned, "<REDACTED>")
    return out


def create_mock_rclone(
    bin_dir: Path,
    remote_root: Path,
    api_log: Path,
    *,
    latency_ms: int = 50,
) -> Path:
    """Create a cross-platform mock `rclone` CLI (POSIX script on Unix, .cmd shim on Windows)."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    remote_root.mkdir(parents=True, exist_ok=True)
    worker_py = bin_dir / "mock_rclone_impl.py"
    worker_py.write_text(
        f"""#!/usr/bin/env python3
import hashlib, json, shutil, sys, time
from pathlib import Path

log_path = Path({str(api_log)!r})
remote_root = Path({str(remote_root)!r})
latency_s = {max(0, latency_ms) / 1000.0!r}

args = sys.argv[1:]
cmd = args[0] if args else ""
log_path.parent.mkdir(parents=True, exist_ok=True)
with log_path.open("a", encoding="utf-8") as lf:
    lf.write(cmd + " " + " ".join(args[1:3]) + "\\n")

if latency_s > 0:
    time.sleep(latency_s)

def resolve(p: str) -> Path:
    if ":" in p and not (len(p) >= 2 and p[1] == ":" and p[0].isalpha()):
        _, rest = p.split(":", 1)
        return remote_root / rest.lstrip("/")
    return Path(p)

if cmd == "copyto":
    if len(args) < 3:
        sys.exit(2)
    src, dst = resolve(args[1]), resolve(args[2])
    if not src.exists():
        print(f"source not found: {{args[1]}}", file=sys.stderr)
        sys.exit(3)
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)
    sys.exit(0)

if cmd == "lsjson":
    stat_path = args[args.index("--stat") + 1]
    target = resolve(stat_path)
    if not target.exists():
        print(f"not found: {{stat_path}}", file=sys.stderr)
        sys.exit(3)
    result = {{"IsDir": target.is_dir(), "Size": target.stat().st_size}}
    if "--hash-type" in args and args[args.index("--hash-type") + 1] == "sha256" and target.is_file():
        digest = hashlib.sha256()
        with target.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        result["Hashes"] = {{"sha256": digest.hexdigest()}}
    print(json.dumps(result))
    sys.exit(0)

print(f"unsupported mock rclone command: {{cmd}}", file=sys.stderr)
sys.exit(1)
""",
        encoding="utf-8",
    )
    if os.name == "nt":
        wrapper = bin_dir / "rclone.cmd"
        wrapper.write_text(f'@echo off\r\n"{sys.executable}" "{worker_py}" %*\r\n', encoding="utf-8")
        return wrapper
    wrapper = bin_dir / "rclone"
    wrapper.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{worker_py}" "$@"\n', encoding="utf-8")
    os.chmod(wrapper, 0o755)
    os.chmod(worker_py, 0o755)
    return wrapper
