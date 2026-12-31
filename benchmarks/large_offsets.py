#!/usr/bin/env python3
"""Resume a generated file across the signed and unsigned 32-bit offset boundaries."""
from __future__ import annotations

import argparse
import hashlib
import http.server
import json
import re
import shutil
import tempfile
import threading
from pathlib import Path

from common import ThreadedHTTPServer, run_cli, runner_cmd, utc_run_id, write_json_report


MIB = 1024 * 1024
TAIL = 12345
RUNNERS = ("python-stdlib", "python-curl", "rust")


def block(index: int) -> bytes:
    # Each MiB has different contents, including on opposite sides of 4 GiB.
    return index.to_bytes(8, "little") * (MIB // 8)


def measure(directory: Path, writer: str, reader: str, quick: bool) -> dict:
    first, second = runner_cmd(writer), runner_cmd(reader)
    split = (4 if quick else 2048) * MIB
    chunk_mib = 2 if quick else 64
    size = 2 * split + TAIL
    partial = (0 if quick else 5 * MIB) + 256 * 1024
    cutoff = split + partial
    if shutil.disk_usage(directory).free < size + 64 * MIB:
        raise RuntimeError("Not enough temporary disk space. Select --temp-dir or use --quick.")
    reference = hashlib.sha256()
    for index in range(size // MIB):
        reference.update(block(index))
    reference.update(block(size // MIB)[:TAIL])
    digest = reference.hexdigest()
    ranges: list[tuple[int, int]] = []
    dropped = threading.Event()

    class Source(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
            if not match:
                self.send_error(416)
                return
            start, end = map(int, match.groups())
            if not 0 <= start <= end < size:
                self.send_error(416)
                return
            if (start, end) != (0, 0) and self.headers.get("If-Match") != '"large-v1"':
                self.send_error(412)
                return
            self.send_response(206)
            self.send_header("Content-Length", str(end - start + 1))
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.send_header("ETag", '"large-v1"')
            self.end_headers()
            stop = end + 1
            if start == split and not dropped.is_set():
                dropped.set()
                stop = cutoff
                self.close_connection = True
            if (start, end) != (0, 0):
                ranges.append((start, stop))
            cursor = start
            while cursor < stop:
                offset = cursor % MIB
                n = min(MIB - offset, stop - cursor)
                self.wfile.write(block(cursor // MIB)[offset:offset + n])
                cursor += n

    dest = directory / "large.bin"
    with ThreadedHTTPServer(("127.0.0.1", 0), Source) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        common = ["--relay", "direct", "--allow-http", f"http://127.0.0.1:{server.server_port}/large.bin",
                  "--expected-size", str(size), "--expected-sha256", digest, "--output", str(dest), "--retries", "0"]
        try:
            rc1, _, err1, elapsed1, _ = run_cli(
                [*first[0], "pull", *first[1], *common, "--concurrency", "1", "--chunk-mib", str(chunk_mib)],
                timeout=300,
            )
            checkpoint = directory / ".large.bin.drill-parts" / "state.json"
            if rc1 != 1 or not dropped.is_set() or dest.exists() or not checkpoint.is_file():
                raise RuntimeError(f"Expected a saved checkpoint and no final output after disconnect. {err1[-300:]}")
            state = json.loads(checkpoint.read_bytes())
            key = str(split // (chunk_mib * MIB))
            progress = state.get("partial", {}).get(key, {})
            if progress.get("written") != partial or not progress.get("sha256"):
                raise RuntimeError(f"Block {key} has no verified prefix of {partial} bytes. {err1[-300:]}")
            rc2, stdout, err2, elapsed2, _ = run_cli(
                [*second[0], "pull", *second[1], *common, "--concurrency", "3", "--chunk-mib", "auto"],
                timeout=300,
            )
            if rc2:
                raise RuntimeError(f"Resume failed. {err2[-300:]}")
        finally:
            server.shutdown()
            thread.join()

    report = json.loads(stdout)
    # Check every byte range, not just the sum, so gaps cannot cancel overlaps.
    ordered = sorted(ranges)
    contiguous = bool(ordered) and ordered[0][0] == 0 and ordered[-1] == (size - TAIL, size)
    contiguous &= all(a[1] == b[0] for a, b in zip(ordered, ordered[1:]))
    ok = (contiguous and report["resumed_bytes"] == cutoff and report["new_completed_bytes"] == size - cutoff
          and report["expected_sha256_verified"] and report["sha256"] == digest
          and dest.stat().st_size == size and not checkpoint.exists())
    return {
        "suite": "large_offsets", "run_id": utc_run_id(), "all_ok": ok, "quick": quick,
        "writer": writer, "reader": reader, "size": size, "chunk_mib": chunk_mib, "tail_bytes": TAIL,
        "expected_resume_at": cutoff, "resumed_bytes": report["resumed_bytes"],
        "new_completed_bytes": report["new_completed_bytes"], "data_requests": len(ordered),
        "contiguous_without_duplicates": contiguous, "sha256": report["sha256"],
        "writer_seconds": elapsed1, "reader_seconds": elapsed2,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--writer", choices=RUNNERS, default="python-stdlib")
    parser.add_argument("--reader", choices=RUNNERS, default="rust")
    parser.add_argument("--temp-dir", type=Path, help="Existing directory with at least 4.1 GiB free")
    parser.add_argument("--quick", action="store_true", help="Smoke test with only 8 MiB + 12,345 bytes")
    parser.add_argument("--output", help="Write a JSON report to this file (default stdout)")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir=args.temp_dir, prefix="drill-offsets-") as tmp:
        result = measure(Path(tmp), args.writer, args.reader, args.quick)
    write_json_report(args.output, result)
    return 0 if result["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
