#!/usr/bin/env python3
"""Install and exercise release packages on their native runners."""
from __future__ import annotations

import argparse
import hashlib
import http.server
import json
import os
import platform
import re
import subprocess
import sys
import tarfile
import tempfile
import threading
import zipfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WINDOWS = os.name == "nt"
EXE = "drill.exe" if WINDOWS else "drill"
DATA = bytes(range(251)) * 5000
DIGEST = hashlib.sha256(DATA).hexdigest()


class Fixture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        m = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
        if self.path != "/sample.bin" or not m:
            self.send_error(416)
            return
        start, end = map(int, m.groups())
        if not 0 <= start <= end < len(DATA):
            self.send_error(416)
            return
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(DATA)}")
        self.send_header("Content-Length", str(end + 1 - start))
        self.send_header("ETag", '"sample-v1"')
        self.end_headers()
        self.wfile.write(DATA[start:end + 1])


def run(cmd, cwd, expected=0):
    env = dict(os.environ, DRILL_NO_DEFAULT_CONFIG="1", PYTHONUTF8="1",
               NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost")
    env.pop("PYTHONPATH", None)
    result = subprocess.run(cmd, check=False, cwd=cwd, env=env, timeout=180,
                            encoding="utf-8", errors="replace", capture_output=True)
    if result.returncode != expected:
        raise RuntimeError(f"{cmd[0]} {cmd[1]} exited {result.returncode} (expected {expected})\n"
                           f"{result.stdout[-1500:]}\n{result.stderr[-1500:]}")
    return result.stdout.strip()


def exercise(binary: Path, work: Path, version: str):
    work.mkdir()
    actual = run([binary, "--version"], work)
    if actual != f"drill {version}":
        raise RuntimeError(f"Unexpected version: {actual}")
    run([binary, "init-config", "--output", "config.json"], work)
    run([binary, "stage", "--rclone-remote", "drive:a b", "--target",
         "https://example.org/a.tif", "--out-dir", "bundle"], work)
    for template, output in [("config.example.json", "config.json"),
                             ("relays/colab-rclone/drill_stage.py", "bundle/drill_stage.py")]:
        if (ROOT / template).read_text(encoding="utf-8") != (work / output).read_text(encoding="utf-8"):
            raise RuntimeError(f"Template mismatch: {output}")

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            report = json.loads(run([binary, "pull", "--relay", "direct", "--allow-http",
                                     f"http://127.0.0.1:{server.server_port}/sample.bin",
                                     "--output", "sample.bin", "--chunk-mib", "1",
                                     "--expected-size", str(len(DATA)), "--expected-sha256", DIGEST,
                                     "--require-sha256"], work))
        finally:
            server.shutdown()
            thread.join()
    sample = work / "sample.bin"
    if not report["expected_sha256_verified"] or sample.read_bytes() != DATA:
        raise RuntimeError("Downloaded bytes did not match the fixture")
    (work / "report.json").write_text(json.dumps(report), encoding="utf-8")
    verify = [binary, "verify", "--list", "report.json", "--out-dir", ".", "--require-sha256"]
    if json.loads(run(verify, work))["passed"] != 1:
        raise RuntimeError("Offline verification did not pass")
    with sample.open("r+b") as stream:
        stream.write(b"!")
    if json.loads(run(verify, work, expected=1))["items"][0]["status"] != "sha256-mismatch":
        raise RuntimeError("Failed to detect same-length corruption")
    print(f"PASS {work.name}: {actual}, templates, ranged transfer, offline verify, corruption rejection")


def package(binary: Path, target: str, tag: str, dist: Path):
    arch = {"amd64": "x86_64", "arm64": "aarch64"}.get(platform.machine().lower(),
                                                     platform.machine().lower())
    suffix = {"Linux": "unknown-linux-gnu", "Darwin": "apple-darwin", "Windows": "pc-windows-msvc"}
    if f"{arch}-{suffix[platform.system()]}" != target:
        raise RuntimeError(f"Runner architecture does not match {target}")
    dist.mkdir()
    archive = dist / (f"drill-{tag}-{target}" + (".zip" if WINDOWS else ".tar.gz"))
    if WINDOWS:
        with zipfile.ZipFile(archive, "x", zipfile.ZIP_DEFLATED) as z:
            z.write(binary, EXE)
    else:
        with tarfile.open(archive, "x:gz") as tar, binary.open("rb") as stream:
            entry = tarfile.TarInfo(EXE)
            entry.size = binary.stat().st_size
            entry.mode = 0o755
            tar.addfile(entry, stream)
    checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
    (dist / "SHA256SUMS.txt").write_bytes(f"{checksum}  {archive.name}\n".encode("ascii"))
    print(f"Built {archive.name} on {platform.system()} {arch}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--target", help="Package and install this native Cargo target")
    mode.add_argument("--published", help="Install an existing GitHub release by tag")
    parser.add_argument("--python-dist", type=Path, help="Also test the CI wheel in an isolated environment")
    args = parser.parse_args()
    version = run([sys.executable, ROOT / "scripts/drill.py", "--version"], ROOT).split()[-1]
    tag = f"v{version}"
    if args.published and args.published != tag:
        raise RuntimeError("Tag does not match the checked-out source")
    dist = ROOT / "dist"
    if args.target:
        package(ROOT / "rust/target" / args.target / "release" / EXE, args.target, tag, dist)
    with tempfile.TemporaryDirectory(prefix="drill release ") as temp:
        work = Path(temp)
        dest = work / "installed bin"
        if WINDOWS:
            installer = ["pwsh", "-NoProfile", "-File", ROOT / "scripts/install.ps1", "-Version", tag,
                         "-Dir", dest]
            if args.target:
                installer += ["-FromDir", dist]
        else:
            installer = ["sh", ROOT / "scripts/install.sh", "--version", tag, "--dir", dest]
            if args.target:
                installer += ["--from-dir", dist]
        print(run(installer, work))
        exercise(dest / EXE, work / "Rust", version)
        if args.target:
            (dist / "SHA256SUMS.txt").rename(dist / f"{args.target}.sha256")
        if args.python_dist:
            wheel = args.python_dist.resolve() / f"drill_bit-{version}-py3-none-any.whl"
            run([sys.executable, "-m", "venv", "venv"], work)
            bindir = work / "venv" / ("Scripts" if WINDOWS else "bin")
            run([bindir / ("python.exe" if WINDOWS else "python"), "-m", "pip", "install",
                 "--no-index", "--no-deps", wheel], work)
            exercise(bindir / EXE, work / "Wheel", version)


if __name__ == "__main__":
    main()
