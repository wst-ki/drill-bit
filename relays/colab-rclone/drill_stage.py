#!/usr/bin/env python3
"""Standard Colab / overseas-node staging script for drill-bit.

Fetches user-specified remote-sensing URLs with high overseas bandwidth,
pushes them to OneDrive / Google Drive / R2 via `rclone`, and writes a
`staged_manifest.json` file that `drill pull --list staged_manifest.json`
can consume directly.

Features:
- Accepts plain URL text lists or JSON manifests (`{"items": [...]}` / `[...]`)
- Secure `--bearer-file` and `--header-file` upstream auth inputs
- Incremental `--skip-existing` & `--sync-remote-manifest` checkpointing across Colab disconnects
- `--continue-on-error` with drill-compatible `failed_stage.json` emission
- Optional `--pack-tar <archive.tar>` to bundle small files and avoid cloud API 429 limits
- Bounded `--workers 1..4` rolling download -> upload -> immediate local cleanup
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Iterable
from urllib.parse import urlsplit


@dataclass(frozen=True)
class StageTask:
    url: str
    output_name: str
    expected_size: int | None = None
    expected_sha256: str | None = None


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _safe_name_from_url(url: str) -> str:
    name = PurePosixPath(urlsplit(url).path).name
    if not name or name in (".", ".."):
        return "download.bin"
    return name


def _disambiguate_name(base_name: str, used: set[str], url: str) -> str:
    if base_name not in used:
        used.add(base_name)
        return base_name
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()[:8]
    p = PurePosixPath(base_name)
    stem = p.stem or base_name
    suffix = p.suffix
    candidate = f"{stem}_{digest}{suffix}"
    counter = 1
    while candidate in used:
        candidate = f"{stem}_{digest}_{counter}{suffix}"
        counter += 1
    used.add(candidate)
    return candidate


def load_stage_inputs(path: Path) -> list[StageTask]:
    """Load plain-text URL list or JSON manifest into StageTask entries."""
    raw_text = path.read_text(encoding="utf-8")
    stripped = raw_text.lstrip()
    used_names: set[str] = set()
    tasks: list[StageTask] = []

    if stripped.startswith("{") or stripped.startswith("["):
        payload = json.loads(raw_text)
        entries = payload.get("items") if isinstance(payload, dict) else payload
        if not isinstance(entries, list):
            raise ValueError("JSON manifest must contain an 'items' array")
        for entry in entries:
            if isinstance(entry, str):
                url = entry.strip()
                if not url:
                    continue
                name = _disambiguate_name(_safe_name_from_url(url), used_names, url)
                tasks.append(StageTask(url=url, output_name=name))
                continue
            if not isinstance(entry, dict):
                raise ValueError("JSON manifest item must be a string or object")
            url_val = entry.get("url") or entry.get("source_url")
            if not url_val or not isinstance(url_val, str):
                raise ValueError("JSON manifest item missing url/source_url")
            url = url_val.strip()
            raw_name = entry.get("output_name") or entry.get("output") or _safe_name_from_url(url)
            safe_name = PurePosixPath(str(raw_name)).name
            if not safe_name or safe_name in (".", ".."):
                safe_name = _safe_name_from_url(url)
            name = _disambiguate_name(safe_name, used_names, url)
            size_val = entry.get("size")
            exp_size = int(size_val) if isinstance(size_val, int) and not isinstance(size_val, bool) and size_val >= 0 else None
            sha_val = entry.get("sha256")
            exp_sha = str(sha_val).strip() if isinstance(sha_val, str) and sha_val.strip() else None
            tasks.append(StageTask(url=url, output_name=name, expected_size=exp_size, expected_sha256=exp_sha))
        return tasks

    for raw in raw_text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name = _disambiguate_name(_safe_name_from_url(line), used_names, line)
        tasks.append(StageTask(url=line, output_name=name))
    return tasks


def load_urls(path: Path) -> list[str]:
    """Backward-compatible helper returning only URLs."""
    return [task.url for task in load_stage_inputs(path)]


def _read_header_args(
    *,
    header_list: Iterable[str],
    bearer_file: Path | None,
    header_file: Path | None,
) -> list[str]:
    headers = list(header_list)
    if bearer_file is not None:
        bf = bearer_file.expanduser()
        if bf.is_symlink() or not bf.is_file():
            raise ValueError(f"Bearer token file invalid or missing: {bf}")
        token = bf.read_text(encoding="utf-8").strip()
        if not token or "\n" in token or "\r" in token:
            raise ValueError("Bearer token file is empty or contains newlines")
        headers.append(f"Authorization: Bearer {token}")
    if header_file is not None:
        hf = header_file.expanduser()
        if hf.is_symlink() or not hf.is_file():
            raise ValueError(f"Header file invalid or missing: {hf}")
        for line in hf.read_text(encoding="utf-8").splitlines():
            item = line.strip()
            if not item or item.startswith("#"):
                continue
            if ":" not in item:
                raise ValueError(f"Invalid header line in {hf}: expected 'Name: Value'")
            headers.append(item)
    return headers


def _atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def _rclone_bin() -> str:
    return shutil.which("rclone") or "rclone"


def _rclone_stat_size(remote_path: str) -> int | None:
    proc = subprocess.run(
        [_rclone_bin(), "lsjson", "--stat", remote_path],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return None
    try:
        meta = json.loads(proc.stdout)
    except ValueError:
        return None
    if isinstance(meta, dict) and not meta.get("IsDir"):
        size = meta.get("Size")
        if isinstance(size, int) and size > 0:
            return size
    return None


def _rclone_upload(local_file: Path, remote_dest: str, *, show_progress: bool = False) -> None:
    cmd = [
        _rclone_bin(),
        "copyto",
        str(local_file),
        remote_dest,
        "--retries",
        "3",
        "--low-level-retries",
        "5",
    ]
    if show_progress:
        cmd.append("--progress")
    subprocess.run(cmd, check=True)


def _curl_quoted(value: object) -> str:
    return (
        '"'
        + str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        + '"'
    )


def _curl_download(url: str, local_file: Path, header_args: list[str]) -> None:
    if not header_args:
        cmd = ["curl", "-fsSL", "--retry", "3", "-o", str(local_file), url]
        proc = subprocess.run(cmd, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"curl failed for {url} (exit {proc.returncode})")
        return

    # Pass headers via stdin --config - so secrets never appear in process argv or error logs.
    cfg_lines = [
        "fail",
        "silent",
        "show-error",
        "location",
        "retry = 3",
        f"url = {_curl_quoted(url)}",
        f"output = {_curl_quoted(local_file)}",
    ]
    for h in header_args:
        cfg_lines.append(f"header = {_curl_quoted(h)}")
    proc = subprocess.run(
        ["curl", "-q", "--config", "-"],
        input="\n".join(cfg_lines),
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"curl failed for {url} (exit {proc.returncode})")


def _staged_path_for(name: str, remote_dir: str, openlist_prefix: str | None) -> str:
    if openlist_prefix:
        return f"{openlist_prefix.rstrip('/')}/{name}"
    return f"{remote_dir.rstrip('/')}/{name}"


def _build_manifest_dict(remote_dir: str, openlist_prefix: str | None, items: list[dict]) -> dict:
    return {
        "version": 1,
        "created_at": _utc_now(),
        "relay_hint": "openlist" if openlist_prefix else "rclone",
        "remote_target": remote_dir,
        "items": items,
    }


def _try_pull_existing_manifest(remote_dir: str, manifest_out: Path) -> None:
    if manifest_out.is_file():
        return
    remote_manifest = f"{remote_dir.rstrip('/')}/{manifest_out.name}"
    proc = subprocess.run(
        [
            _rclone_bin(),
            "copyto",
            remote_manifest,
            str(manifest_out),
            "--retries",
            "2",
            "--low-level-retries",
            "3",
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0 and manifest_out.is_file():
        print(f"Loaded remote manifest checkpoint: {remote_manifest}", flush=True)


def _load_existing_manifest_items(manifest_out: Path) -> dict[tuple[str, str], dict]:
    if not manifest_out.is_file():
        return {}
    try:
        payload = json.loads(manifest_out.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    items = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        return {}
    out: dict[tuple[str, str], dict] = {}
    for item in items:
        if isinstance(item, dict) and item.get("source_url") and item.get("output_name"):
            out[(str(item["source_url"]), str(item["output_name"]))] = item
    return out


def stage_one(
    url: str,
    remote_dir: str,
    *,
    output_name: str | None = None,
    expected_size: int | None = None,
    expected_sha256: str | None = None,
    openlist_prefix: str | None = None,
    work_dir: Path,
    header_args: list[str],
    skip_existing: bool = False,
    existing_items: dict[tuple[str, str], dict] | None = None,
    show_progress: bool = False,
) -> dict:
    name = output_name or _safe_name_from_url(url)
    remote_dest = f"{remote_dir.rstrip('/')}/{name}"
    staged_path = _staged_path_for(name, remote_dir, openlist_prefix)

    if skip_existing:
        if existing_items and (url, name) in existing_items:
            prev = dict(existing_items[(url, name)])
            prev_size = prev.get("size")
            if expected_size is None or prev_size == expected_size:
                print(f"  [skip] already in manifest: {name}", flush=True)
                return prev
        remote_size = _rclone_stat_size(remote_dest)
        if remote_size is not None and (expected_size is None or remote_size == expected_size):
            print(f"  [skip] already on remote ({remote_size} bytes): {name}", flush=True)
            return {
                "source_url": url,
                "staged_path": staged_path,
                "output_name": name,
                "size": remote_size,
                "sha256": expected_sha256,
                "skipped_existing": True,
            }

    local_file = work_dir / name
    try:
        _curl_download(url, local_file, header_args)
        size = local_file.stat().st_size
        if expected_size is not None and size != expected_size:
            raise RuntimeError(f"Size mismatch for {name}: expected {expected_size}, got {size}")
        digest = sha256_file(local_file)
        if expected_sha256 and digest.lower() != expected_sha256.lower():
            raise RuntimeError(f"SHA-256 mismatch for {name}: expected {expected_sha256}, got {digest}")

        _rclone_upload(local_file, remote_dest, show_progress=show_progress)
    finally:
        local_file.unlink(missing_ok=True)

    return {
        "source_url": url,
        "staged_path": staged_path,
        "output_name": name,
        "size": size,
        "sha256": digest,
    }


def stage_pack_tar(
    tasks: list[StageTask],
    archive_name: str,
    remote_dir: str,
    *,
    openlist_prefix: str | None = None,
    work_dir: Path,
    header_args: list[str],
    continue_on_error: bool = False,
) -> tuple[dict | None, list[dict]]:
    safe_archive = PurePosixPath(archive_name).name
    if not safe_archive or safe_archive in (".", ".."):
        raise ValueError(f"Invalid --pack-tar archive name: {archive_name}")
    if not safe_archive.endswith(".tar"):
        safe_archive = f"{safe_archive}.tar"

    tar_path = work_dir / safe_archive
    members: list[dict] = []
    failures: list[dict] = []
    try:
        with tarfile.open(tar_path, mode="w") as tf:
            for idx, task in enumerate(tasks, 1):
                print(f"[{idx}/{len(tasks)}] Packing {task.output_name}", flush=True)
                local_file = work_dir / f".pack-{idx:05d}-{task.output_name}"
                try:
                    _curl_download(task.url, local_file, header_args)
                    size = local_file.stat().st_size
                    if task.expected_size is not None and size != task.expected_size:
                        raise RuntimeError(
                            f"Size mismatch for {task.output_name}: expected {task.expected_size}, got {size}"
                        )
                    digest = sha256_file(local_file)
                    if task.expected_sha256 and digest.lower() != task.expected_sha256.lower():
                        raise RuntimeError(
                            f"SHA-256 mismatch for {task.output_name}: expected {task.expected_sha256}, got {digest}"
                        )
                    tf.add(local_file, arcname=task.output_name)
                    members.append(
                        {
                            "source_url": task.url,
                            "output_name": task.output_name,
                            "size": size,
                            "sha256": digest,
                        }
                    )
                except Exception as exc:
                    if not continue_on_error:
                        raise
                    failures.append(
                        {
                            "url": task.url,
                            "output_name": task.output_name,
                            "size": task.expected_size,
                            "sha256": task.expected_sha256,
                            "error": str(exc),
                        }
                    )
                finally:
                    local_file.unlink(missing_ok=True)

        if not members:
            return None, failures

        tar_size = tar_path.stat().st_size
        tar_sha = sha256_file(tar_path)
        remote_dest = f"{remote_dir.rstrip('/')}/{safe_archive}"
        _rclone_upload(tar_path, remote_dest, show_progress=True)
        entry = {
            "source_url": f"pack-tar://{safe_archive}",
            "staged_path": _staged_path_for(safe_archive, remote_dir, openlist_prefix),
            "output_name": safe_archive,
            "size": tar_size,
            "sha256": tar_sha,
            "members": members,
        }
        return entry, failures
    finally:
        tar_path.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--urls-file", type=Path, required=True, help="Text URL list or JSON manifest file")
    parser.add_argument("--remote", required=True, help="rclone destination, e.g. onedrive:remote-sensing")
    parser.add_argument("--openlist-prefix", default=None, help="Corresponding OpenList mount prefix, e.g. /onedrive/remote-sensing")
    parser.add_argument("--manifest-out", type=Path, default=Path("staged_manifest.json"))
    parser.add_argument("--failed-out", type=Path, default=None, help="Optional JSON path for failed stage items")
    parser.add_argument("--header", action="append", default=[], help="Optional curl header, e.g. 'Authorization: Bearer ...'")
    parser.add_argument("--bearer-file", type=Path, default=None, help="File containing upstream Bearer token (0600)")
    parser.add_argument("--header-file", type=Path, default=None, help="File containing extra curl headers (one per line)")
    parser.add_argument("--workers", type=int, default=1, help="Bounded concurrent staging workers (1..4, default 1)")
    parser.add_argument("--skip-existing", action="store_true", help="Skip items already in manifest or on remote")
    parser.add_argument("--sync-remote-manifest", action="store_true", help="Pull existing manifest at startup and push after each item")
    parser.add_argument("--continue-on-error", action="store_true", help="Record failed items to failed_stage.json and continue")
    parser.add_argument("--pack-tar", default=None, help="Pack all files into a single uncompressed .tar archive before upload")
    args = parser.parse_args(argv)

    if not 1 <= args.workers <= 4:
        print("--workers must be between 1 and 4", file=sys.stderr)
        return 2

    if not shutil.which("rclone"):
        print("rclone is required (install via `curl https://rclone.org/install.sh | sudo bash` in Colab)", file=sys.stderr)
        return 2

    try:
        header_args = _read_header_args(
            header_list=args.header,
            bearer_file=args.bearer_file,
            header_file=args.header_file,
        )
        tasks = load_stage_inputs(args.urls_file)
    except (OSError, ValueError) as exc:
        print(f"Input error: {exc}", file=sys.stderr)
        return 2

    if not tasks:
        print("No URLs or items found in input file.", file=sys.stderr)
        return 2

    manifest_out = args.manifest_out
    if args.sync_remote_manifest:
        _try_pull_existing_manifest(args.remote, manifest_out)
    existing_items = _load_existing_manifest_items(manifest_out) if args.skip_existing else {}

    free_gib = shutil.disk_usage(tempfile.gettempdir()).free / (1024 ** 3)
    print(f"Temp disk free: {free_gib:.1f} GiB | items: {len(tasks)} | workers: {args.workers}", flush=True)

    items: list[dict] = []
    failures: list[dict] = []
    lock = threading.Lock()

    def _flush_manifest(push_remote: bool) -> None:
        manifest = _build_manifest_dict(args.remote, args.openlist_prefix, items)
        _atomic_write_json(manifest_out, manifest)
        if push_remote:
            _rclone_upload(manifest_out, f"{args.remote.rstrip('/')}/{manifest_out.name}", show_progress=False)

    with tempfile.TemporaryDirectory(prefix="drill-stage-") as tmp:
        work_dir = Path(tmp)
        if args.pack_tar:
            entry, pack_failures = stage_pack_tar(
                tasks,
                args.pack_tar,
                args.remote,
                openlist_prefix=args.openlist_prefix,
                work_dir=work_dir,
                header_args=header_args,
                continue_on_error=args.continue_on_error,
            )
            failures.extend(pack_failures)
            if entry is not None:
                items.append(entry)
                _flush_manifest(push_remote=args.sync_remote_manifest)
        elif args.workers == 1:
            for idx, task in enumerate(tasks, 1):
                print(f"[{idx}/{len(tasks)}] Staging {task.url}", flush=True)
                try:
                    entry = stage_one(
                        task.url,
                        args.remote,
                        output_name=task.output_name,
                        expected_size=task.expected_size,
                        expected_sha256=task.expected_sha256,
                        openlist_prefix=args.openlist_prefix,
                        work_dir=work_dir,
                        header_args=header_args,
                        skip_existing=args.skip_existing,
                        existing_items=existing_items,
                        show_progress=True,
                    )
                    items.append(entry)
                    if args.sync_remote_manifest:
                        _flush_manifest(push_remote=True)
                except Exception as exc:
                    if not args.continue_on_error:
                        if items:
                            _flush_manifest(push_remote=False)
                        print(f"Stage failed on {task.output_name}: {exc}", file=sys.stderr)
                        return 1
                    print(f"  [failed] {task.output_name}: {exc}", file=sys.stderr, flush=True)
                    failures.append(
                        {
                            "url": task.url,
                            "output_name": task.output_name,
                            "size": task.expected_size,
                            "sha256": task.expected_sha256,
                            "error": str(exc),
                        }
                    )
        else:
            def _run_indexed(idx: int, task: StageTask) -> tuple[int, dict]:
                print(f"[{idx}/{len(tasks)}] Staging {task.url}", flush=True)
                entry = stage_one(
                    task.url,
                    args.remote,
                    output_name=task.output_name,
                    expected_size=task.expected_size,
                    expected_sha256=task.expected_sha256,
                    openlist_prefix=args.openlist_prefix,
                    work_dir=work_dir,
                    header_args=header_args,
                    skip_existing=args.skip_existing,
                    existing_items=existing_items,
                    show_progress=False,
                )
                return idx, entry

            results_by_idx: dict[int, dict] = {}
            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                fut_map = {pool.submit(_run_indexed, idx, task): (idx, task) for idx, task in enumerate(tasks, 1)}
                for fut in as_completed(fut_map):
                    idx, task = fut_map[fut]
                    try:
                        done_idx, entry = fut.result()
                        with lock:
                            results_by_idx[done_idx] = entry
                            items[:] = [results_by_idx[k] for k in sorted(results_by_idx)]
                            if args.sync_remote_manifest:
                                _flush_manifest(push_remote=True)
                    except Exception as exc:
                        if not args.continue_on_error:
                            for pending in fut_map:
                                pending.cancel()
                            with lock:
                                if items:
                                    _flush_manifest(push_remote=False)
                            print(f"Stage failed on {task.output_name}: {exc}", file=sys.stderr)
                            return 1
                        print(f"  [failed] {task.output_name}: {exc}", file=sys.stderr, flush=True)
                        with lock:
                            failures.append(
                                {
                                    "url": task.url,
                                    "output_name": task.output_name,
                                    "size": task.expected_size,
                                    "sha256": task.expected_sha256,
                                    "error": str(exc),
                                }
                            )

    _flush_manifest(push_remote=True)

    if failures:
        failed_out = args.failed_out or (manifest_out.parent / "failed_stage.json")
        _atomic_write_json(
            failed_out,
            {
                "version": 1,
                "created_at": _utc_now(),
                "items": failures,
            },
        )
        print(f"Wrote failed manifest: {failed_out} ({len(failures)} failed).", file=sys.stderr)
        print(f"Done with failures. Wrote {manifest_out} ({len(items)} succeeded, {len(failures)} failed).")
        return 1

    print(f"Done. Wrote {manifest_out} ({len(items)} items).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
