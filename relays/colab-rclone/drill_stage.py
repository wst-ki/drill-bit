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
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Iterable
from urllib.parse import quote, urlsplit, urlunsplit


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


def _validate_task(task: StageTask) -> StageTask:
    parsed = urlsplit(task.url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname
            or parsed.username is not None or parsed.password is not None
            or "\\" in task.url or parsed.port == 0 or any(c.isspace() for c in parsed.netloc)
            or any(ord(c) < 32 for c in task.url)):
        raise ValueError("Expected an HTTP(S) URL without embedded credentials")
    name = task.output_name
    if (not name.strip() or name in (".", "..") or any(c in name for c in "/\\:")
            or any(ord(c) < 32 for c in name)):
        raise ValueError("output_name must be a single filename")
    if task.expected_size is not None and (type(task.expected_size) is not int or not 0 <= task.expected_size < 2**64):
        raise ValueError("size must be a non-negative integer")
    digest = task.expected_sha256
    if digest is not None and (not isinstance(digest, str) or not re.fullmatch(r"[a-fA-F0-9]{64}", digest)):
        raise ValueError("sha256 must contain exactly 64 hexadecimal digits")
    return task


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


def load_stage_inputs(path: Path, *, retry_info: dict | None = None) -> list[StageTask]:
    """Load plain-text URL list or JSON manifest into StageTask entries."""
    raw_text = path.read_text(encoding="utf-8-sig")
    stripped = raw_text.lstrip()
    used_names: set[str] = set()
    tasks: list[StageTask] = []

    if stripped.startswith("{") or stripped.startswith("["):
        payload = json.loads(raw_text)
        if isinstance(payload, dict) and "incomplete_count" in payload:
            if type(payload["incomplete_count"]) is not int or payload["incomplete_count"] != 0:
                raise ValueError("Incomplete manifest. Use the original plan or the paired failed stage list")
        if isinstance(payload, dict) and "retry_from" in payload and retry_info is not None:
            retry = payload["retry_from"]
            if not isinstance(retry, dict) or not isinstance(retry.get("manifest_name"), str) or not retry["manifest_name"]:
                raise ValueError("Invalid retry checkpoint")
            retry_info.update(retry)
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
            raw_name = entry.get("output_name")
            if raw_name is None:
                raw_name = entry.get("output")
            if raw_name is None:
                raw_name = _safe_name_from_url(url)
            if not isinstance(raw_name, str):
                raise ValueError("Invalid output_name")
            name = _disambiguate_name(raw_name, used_names, url)
            tasks.append(StageTask(url, name, entry.get("size"), entry.get("sha256")))
        return [_validate_task(task) for task in tasks]

    for raw in raw_text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name = _disambiguate_name(_safe_name_from_url(line), used_names, line)
        tasks.append(StageTask(url=line, output_name=name))
    return [_validate_task(task) for task in tasks]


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
    if path.is_symlink():
        raise ValueError(f"Refusing a symlink for {path.name}")
    fd, name = tempfile.mkstemp(prefix=".drill-stage-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def _rclone_bin() -> str:
    return shutil.which("rclone") or "rclone"


def _rclone_stat(remote_path: str, *, want_hash: bool) -> tuple[int, str | None] | None:
    cmd = [_rclone_bin(), "lsjson", "--stat", remote_path]
    if want_hash:
        cmd += ["--hash-type", "sha256"]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode in (3, 4):
        return None
    if proc.returncode != 0:
        raise RuntimeError(f"Unable to check remote file (rclone exit {proc.returncode})")
    try:
        meta = json.loads(proc.stdout)
    except ValueError as exc:
        raise RuntimeError("Invalid rclone stat output") from exc
    if (not isinstance(meta, dict) or meta.get("IsDir") is not False
            or type(meta.get("Size")) is not int or meta["Size"] < 0):
        raise RuntimeError("Expected a remote file with a known size")
    hashes = meta.get("Hashes") or {}
    digest = hashes.get("sha256") if isinstance(hashes, dict) else None
    return meta["Size"], digest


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
    if subprocess.run(cmd, check=False).returncode:
        raise RuntimeError(f"rclone upload failed for {local_file.name}")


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
    # Signed URLs, like upstream headers, belong on stdin rather than in process arguments.
    if not url.isascii() or " " in url:
        parts = urlsplit(url)
        safe = "/:[]@!$&'()*+,;=%"
        url = urlunsplit((parts.scheme, parts.netloc, quote(parts.path, safe=safe),
                          quote(parts.query, safe=safe + "?"), ""))
    cfg_lines = [
        "fail",
        "silent",
        "location",
        "globoff",
        'proto = "=http,https"',
        'proto-redir = "=http,https"',
        "connect-timeout = 20",
        "speed-time = 60",
        "speed-limit = 1024",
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
        raise RuntimeError(f"curl failed (exit {proc.returncode})")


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
    manifest_out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".drill-manifest-", dir=manifest_out.parent) as tmp:
        local = Path(tmp) / manifest_out.name
        proc = subprocess.run(
            [_rclone_bin(), "copyto", remote_manifest, str(local), "--retries", "2", "--low-level-retries", "3"],
            capture_output=True, text=True,
        )
        if proc.returncode in (3, 4):
            return
        if proc.returncode != 0 or not local.is_file():
            raise RuntimeError(f"Cannot read remote checkpoint (rclone exit {proc.returncode})")
        _load_existing_manifest_items(local, remote_dir)
        os.replace(local, manifest_out)
    print(f"Loaded remote manifest checkpoint: {manifest_out.name}", flush=True)


def _load_existing_manifest_items(
    manifest_out: Path, remote_dir: str, *, metadata: dict | None = None,
) -> dict[tuple[str, str], dict]:
    if not manifest_out.is_file():
        return {}
    payload = json.loads(manifest_out.read_text(encoding="utf-8-sig"))
    remote = payload.get("remote_target") if isinstance(payload, dict) else None
    if not isinstance(remote, str) or remote.rstrip("/") != remote_dir.rstrip("/"):
        raise ValueError("Manifest checkpoint belongs to a different remote, use a new manifest path")
    items = payload.get("items")
    pending = payload.get("pending_items", [])
    if not isinstance(items, list) or not isinstance(pending, list):
        raise ValueError("Invalid manifest checkpoint: missing items")
    out: dict[tuple[str, str], dict] = {}
    for item in items + pending:
        if not isinstance(item, dict) or not item.get("source_url") or not item.get("output_name"):
            raise ValueError("Invalid manifest checkpoint item")
        key = (str(item["source_url"]), str(item["output_name"]))
        if key in out:
            raise ValueError("Duplicate manifest checkpoint item")
        out[key] = item
    if metadata is not None:
        metadata.update(payload)
    return out


def _restore_retry_order(
    tasks: list[StageTask], retry: dict, checkpoint: dict,
) -> tuple[list[StageTask], set[int]]:
    """Reconstruct the original order, but never silently redownload prior successes."""
    completed = checkpoint.get("items", [])
    slots, total = retry.get("positions"), retry.get("total")
    if (not retry.get("run_id") or retry["run_id"] != checkpoint.get("run_id")
            or type(total) is not int or total != len(completed) + len(tasks)
            or checkpoint.get("incomplete_count") != len(tasks)
            or not isinstance(slots, list) or len(slots) != len(tasks)
            or any(type(i) is not int or not 1 <= i <= total for i in slots)
            or slots != sorted(set(slots))):
        raise ValueError("Missing, stale or incomplete retry checkpoint. Rerun the original plan with --skip-existing")
    retry_tasks = dict(zip(slots, tasks))
    confirmed = iter(completed)
    ordered: list[StageTask] = []
    recheck: set[int] = set()
    for idx in range(1, total + 1):
        if idx in retry_tasks:
            ordered.append(retry_tasks[idx])
        else:
            item = next(confirmed)
            url, name = item["source_url"], item["output_name"]
            if not isinstance(url, str) or not isinstance(name, str) or item.get("size") is None:
                raise ValueError("Invalid confirmed item in retry checkpoint")
            ordered.append(_validate_task(StageTask(url, name, item["size"], item.get("sha256"))))
            recheck.add(idx)
    if len({t.output_name for t in ordered}) != total:
        raise ValueError("Duplicate output name in retry checkpoint")
    return ordered, recheck


def _existing_entry(
    url: str, name: str, remote_dir: str, openlist_prefix: str | None,
    expected_size: int | None, expected_sha256: str | None, prev: dict,
) -> dict | None:
    prev_sha = prev.get("sha256")
    if not isinstance(prev_sha, str) or not re.fullmatch(r"[A-Fa-f0-9]{64}", prev_sha):
        prev_sha = None
    wanted_sha = expected_sha256 or prev_sha
    wanted_size = expected_size if expected_size is not None else prev.get("size")
    remote = _rclone_stat(f"{remote_dir.rstrip('/')}/{name}", want_hash=bool(wanted_sha))
    if remote is None:
        return None
    remote_size, remote_sha = remote
    if wanted_size is not None and (type(wanted_size) is not int or remote_size != wanted_size):
        raise RuntimeError(f"Remote size mismatch for {name}, refusing to skip")
    if wanted_sha and remote_sha:
        if not isinstance(remote_sha, str) or remote_sha.lower() != wanted_sha.lower():
            raise RuntimeError(f"Remote SHA-256 mismatch for {name}, refusing to skip")
        verified = "remote-sha256"
    elif wanted_sha and prev_sha and prev_sha.lower() == wanted_sha.lower() and prev.get("size") == remote_size:
        verified = "prior-sha256+remote-size"
    elif wanted_size is not None and not wanted_sha:
        verified = "remote-size"
    else:
        raise RuntimeError(f"Cannot verify existing remote file {name}, use a new remote path")
    return {
        "source_url": url,
        "staged_path": _staged_path_for(name, remote_dir, openlist_prefix),
        "output_name": name,
        "size": remote_size,
        "sha256": wanted_sha,
        "skipped_existing": True,
        "verified": verified,
    }


def _print_skip(entry: dict) -> None:
    print(f"  [skip] {entry['output_name']} ({entry['size']} bytes, {entry['verified']})", flush=True)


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
    recheck_only: bool = False,
    existing_items: dict[tuple[str, str], dict] | None = None,
    show_progress: bool = False,
) -> dict:
    name = output_name or _safe_name_from_url(url)
    remote_dest = f"{remote_dir.rstrip('/')}/{name}"
    staged_path = _staged_path_for(name, remote_dir, openlist_prefix)

    if skip_existing or recheck_only:
        prev = (existing_items or {}).get((url, name), {})
        existing = _existing_entry(url, name, remote_dir, openlist_prefix, expected_size, expected_sha256, prev)
        if existing:
            _print_skip(existing)
            return existing
        if recheck_only:
            raise RuntimeError(f"Previously staged file {name} is missing, rerun the original plan with --skip-existing")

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


def _archive_name(name: str) -> str:
    if (not name.strip() or name in (".", "..") or any(c in name for c in "/\\:")
            or any(ord(c) < 32 for c in name)):
        raise ValueError("--pack-tar requires a single filename")
    return name if name.endswith(".tar") else name + ".tar"


def stage_pack_tar(
    tasks: list[StageTask],
    archive_name: str,
    remote_dir: str,
    *,
    openlist_prefix: str | None = None,
    work_dir: Path,
    header_args: list[str],
    continue_on_error: bool = False,
    skip_existing: bool = False,
    existing_items: dict[tuple[str, str], dict] | None = None,
) -> tuple[dict | None, list[dict]]:
    safe_archive = _archive_name(archive_name)
    if skip_existing:
        url = f"pack-tar://{safe_archive}"
        prev = (existing_items or {}).get((url, safe_archive), {})
        existing = _existing_entry(url, safe_archive, remote_dir, openlist_prefix, None, None, prev)
        if existing:
            members = prev.get("members")
            if not isinstance(members, list) or len(members) != len(tasks) or not existing["sha256"]:
                raise RuntimeError("Cannot verify archive members, choose a new --pack-tar filename")
            for task, member in zip(tasks, members):
                if (not isinstance(member, dict) or member.get("source_url") != task.url
                        or member.get("output_name") != task.output_name
                        or (task.expected_size is not None and task.expected_size != member.get("size"))
                        or (task.expected_sha256 and task.expected_sha256.lower() != member.get("sha256"))):
                    raise RuntimeError("Archive inputs changed, choose a new --pack-tar filename")
            existing["members"] = members
            _print_skip(existing)
            return existing, []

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
    parser.add_argument("--skip-existing", action="store_true", help="Recheck remote files before skipping, including packed archives")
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
        retry_info: dict = {}
        tasks = load_stage_inputs(args.urls_file, retry_info=retry_info)
    except (OSError, ValueError) as exc:
        print(f"Input error: {exc}", file=sys.stderr)
        return 2

    if not tasks:
        print("No URLs or items found in input file.", file=sys.stderr)
        return 2

    try:
        return _stage_batch(args, tasks, header_args, retry_info)
    except (OSError, RuntimeError, ValueError, tarfile.TarError) as exc:
        print(f"Stage stopped: {exc}", file=sys.stderr)
        return 1


def _stage_batch(args: argparse.Namespace, tasks: list[StageTask], header_args: list[str], retry: dict) -> int:
    remote = args.remote.rstrip("/")
    if not remote or remote.startswith("-") or ":" not in remote or any(ord(c) < 32 for c in remote):
        raise ValueError("--remote requires an rclone remote such as drive:staging")
    manifest = args.manifest_out
    run_id = os.environ.get("DRILL_STAGE_RUN_ID") or uuid.uuid4().hex
    if not re.fullmatch(r"[a-f0-9]{32}", run_id):
        raise ValueError("Invalid DRILL_STAGE_RUN_ID")
    failed = args.failed_out or manifest.with_name("failed_stage.json")
    protected = {p.resolve() for p in (args.urls_file, args.bearer_file, args.header_file) if p is not None}
    if manifest.is_symlink() or manifest.resolve() in protected:
        raise ValueError("Manifest path conflicts with input or authentication file")
    protected.add(manifest.resolve())
    if args.continue_on_error:
        if args.failed_out:
            if failed.resolve() in protected or failed.is_symlink() or failed.exists():
                raise ValueError("--failed-out must be a new path distinct from input and output")
        else:
            n = 0
            while failed.resolve() in protected or failed.exists() or failed.is_symlink():
                n += 1
                failed = manifest.with_name(f"failed_stage.{n}.json")
    archive = _archive_name(args.pack_tar) if args.pack_tar else None
    merge = retry.get("manifest_name") == manifest.name
    if merge and (retry.get("archive") or archive or retry.get("remote_target") != remote
                  or retry.get("openlist_prefix") != args.openlist_prefix):
        raise ValueError("Cannot merge different destinations or packed subsets. Choose a new --manifest-out")
    if archive and archive == retry.get("archive") and retry.get("remote_target") == remote:
        raise ValueError("Choose a new --pack-tar filename for a partial retry")
    if args.sync_remote_manifest or merge:
        _try_pull_existing_manifest(remote, manifest)
    metadata: dict = {}
    old = _load_existing_manifest_items(manifest, remote, metadata=metadata) if (
        args.skip_existing or args.sync_remote_manifest or merge
    ) else {}
    recheck: set[int] = set()
    if merge:
        tasks, recheck = _restore_retry_order(tasks, retry, metadata)
    names = {archive} if archive else {t.output_name for t in tasks}
    if manifest.name in names:
        raise ValueError("Manifest name conflicts with staged data")
    previous = old if args.skip_existing or merge else {}
    active = ({(f"pack-tar://{name}", name) for name in names} if args.pack_tar
              else {(task.url, task.output_name) for task in tasks})
    if old.keys() - active:
        raise ValueError("Existing manifest contains other files. Use the original plan or a new --manifest-out")
    remaining = {key: entry for key, entry in previous.items() if key in active}
    free_gib = shutil.disk_usage(tempfile.gettempdir()).free / (1024 ** 3)
    print(f"Temp disk free: {free_gib:.1f} GiB | items: {len(tasks)} | workers: {args.workers}", flush=True)

    results: dict[int, dict] = {}
    failures: dict[int, dict] = {}
    sync_error = None
    dirty = False

    def save_success(idx: int, entry: dict) -> None:
        nonlocal dirty, sync_error
        results[idx] = entry
        remaining.pop((entry["source_url"], entry["output_name"]), None)
        doc = _build_manifest_dict(remote, args.openlist_prefix, [results[i] for i in sorted(results)])
        doc["run_id"] = run_id
        confirmed = len(entry["members"]) if args.pack_tar else len(results)
        doc["incomplete_count"] = len(tasks) - confirmed
        if remaining:
            # Survive a second disconnect before rechecking every prior file. Only
            # freshly confirmed entries appear in the client-facing "items" list.
            doc["pending_items"] = list(remaining.values())
        _atomic_write_json(manifest, doc)
        dirty = True
        if args.sync_remote_manifest and sync_error is None and not entry.get("skipped_existing"):
            try:
                _rclone_upload(manifest, f"{remote}/{manifest.name}")
                dirty = False
            except (OSError, RuntimeError) as exc:
                # The data has already been uploaded. Drain running transfers,
                # save their receipts locally, and never label them data failures.
                sync_error = exc

    def save_failures() -> None:
        if args.continue_on_error:
            doc = {
                "version": 1, "created_at": _utc_now(), "items": [failures[i] for i in sorted(failures)],
            }
            if len(failures) < len(tasks):
                doc["retry_from"] = {
                    "run_id": run_id, "manifest_name": manifest.name, "remote_target": remote,
                    "openlist_prefix": args.openlist_prefix, "archive": archive,
                    "total": len(tasks), "positions": sorted(failures),
                }
            _atomic_write_json(failed, doc)

    with tempfile.TemporaryDirectory(prefix="drill-stage-") as tmp:
        work_dir = Path(tmp)
        if args.pack_tar:
            entry, errors = stage_pack_tar(
                tasks, args.pack_tar, remote, openlist_prefix=args.openlist_prefix, work_dir=work_dir,
                header_args=header_args, continue_on_error=args.continue_on_error,
                skip_existing=args.skip_existing, existing_items=previous,
            )
            if errors:
                failures.update(enumerate(errors, 1))
                save_failures()
            if entry is not None:
                save_success(1, entry)
        else:
            jobs = iter(enumerate(tasks, 1))
            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                running = {}
                while True:
                    while (len(running) < args.workers and sync_error is None
                           and (not failures or args.continue_on_error)):
                        job = next(jobs, None)
                        if job is None:
                            break
                        idx, task = job
                        print(f"[{idx}/{len(tasks)}] Staging {task.output_name}", flush=True)
                        future = pool.submit(
                            stage_one, task.url, remote, output_name=task.output_name,
                            expected_size=task.expected_size, expected_sha256=task.expected_sha256,
                            openlist_prefix=args.openlist_prefix, work_dir=work_dir, header_args=header_args,
                            skip_existing=args.skip_existing, recheck_only=idx in recheck,
                            existing_items=previous, show_progress=args.workers == 1,
                        )
                        running[future] = job
                    if not running:
                        break
                    done, _ = wait(running, return_when=FIRST_COMPLETED)
                    for future in done:
                        idx, task = running.pop(future)
                        try:
                            entry = future.result()
                        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                            print(f"  [failed] {task.output_name}: {exc}", file=sys.stderr, flush=True)
                            failures[idx] = {
                                "url": task.url, "output_name": task.output_name, "size": task.expected_size,
                                "sha256": task.expected_sha256, "error": str(exc),
                            }
                            save_failures()
                        else:
                            save_success(idx, entry)

    if sync_error is not None:
        raise RuntimeError(f"Manifest sync failed, local progress is saved in {manifest}: {sync_error}")
    if dirty:
        _rclone_upload(manifest, f"{remote}/{manifest.name}")
    if failures and args.continue_on_error:
        print(f"Wrote failed manifest: {failed} ({len(failures)} failed).", file=sys.stderr)
    print(f"Done. {len(results)} staged, {len(failures)} failed.")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
