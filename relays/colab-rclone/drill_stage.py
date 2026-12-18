#!/usr/bin/env python3
"""Standard Colab / overseas-node staging script for drill-bit.

Fetches user-specified remote-sensing URLs with high overseas bandwidth,
pushes them to OneDrive / Google Drive / R2 via `rclone`, and writes a
`staged_manifest.json` file that `drill pull --list staged_manifest.json`
can consume directly.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def load_urls(path: Path) -> list[str]:
    urls: list[str] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        urls.append(line)
    return urls


def stage_one(
    url: str,
    remote_dir: str,
    *,
    openlist_prefix: str | None = None,
    work_dir: Path,
    header_args: list[str],
) -> dict:
    name = Path(urlsplit(url).path).name or "download.bin"
    local_file = work_dir / name
    cmd = ["curl", "-fsSL", "--retry", "3", "-o", str(local_file)]
    for h in header_args:
        cmd.extend(["-H", h])
    cmd.append(url)
    subprocess.run(cmd, check=True)

    size = local_file.stat().st_size
    digest = sha256_file(local_file)

    remote_dest = f"{remote_dir.rstrip('/')}/{name}"
    subprocess.run(
        [
            "rclone",
            "copyto",
            str(local_file),
            remote_dest,
            "--retries",
            "3",
            "--low-level-retries",
            "5",
            "--progress",
        ],
        check=True,
    )
    local_file.unlink(missing_ok=True)

    staged_path = (
        f"{openlist_prefix.rstrip('/')}/{name}"
        if openlist_prefix
        else remote_dest
    )
    return {
        "source_url": url,
        "staged_path": staged_path,
        "output_name": name,
        "size": size,
        "sha256": digest,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--urls-file", type=Path, required=True, help="Text file of URLs (one per line)")
    parser.add_argument("--remote", required=True, help="rclone destination, e.g. onedrive:remote-sensing")
    parser.add_argument("--openlist-prefix", default=None, help="Corresponding OpenList mount prefix, e.g. /onedrive/remote-sensing")
    parser.add_argument("--manifest-out", type=Path, default=Path("staged_manifest.json"))
    parser.add_argument("--header", action="append", default=[], help="Optional curl header, e.g. 'Authorization: Bearer ...'")
    args = parser.parse_args()

    if not shutil.which("rclone"):
        print("rclone is required (install via `curl https://rclone.org/install.sh | sudo bash` in Colab)", file=sys.stderr)
        return 2

    urls = load_urls(args.urls_file)
    items = []
    with tempfile.TemporaryDirectory(prefix="drill-stage-") as tmp:
        work_dir = Path(tmp)
        for idx, url in enumerate(urls, 1):
            print(f"[{idx}/{len(urls)}] Staging {url}", flush=True)
            items.append(
                stage_one(
                    url,
                    args.remote,
                    openlist_prefix=args.openlist_prefix,
                    work_dir=work_dir,
                    header_args=args.header,
                )
            )

    manifest = {
        "version": 1,
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "relay_hint": "openlist" if args.openlist_prefix else "rclone",
        "remote_target": args.remote,
        "items": items,
    }
    args.manifest_out.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    subprocess.run(
        [
            "rclone",
            "copyto",
            str(args.manifest_out),
            f"{args.remote.rstrip('/')}/{args.manifest_out.name}",
            "--retries",
            "3",
            "--low-level-retries",
            "5",
        ],
        check=True,
    )
    print(f"Done. Wrote {args.manifest_out} ({len(items)} items).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
