"""Direct pass-through relay (baseline without intermediate hops)."""
from __future__ import annotations

import hashlib
import os
import tempfile
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from typing import Callable

from ..client import (
    DownloadError,
    HttpClient,
    HttpValidator,
    check_batch_cancelled,
    fetch_http_range_to_offset,
    get_with_retries,
    probe_http_range,
    probe_http_source,
    publish_file,
    reject_checkpoint_for_fallback,
    resolve_chunk_mib,
    run_chunked_download,
)
from ..source import SourceTarget
from .base import ProbeInfo, RelayAdapter


def download_single_stream(
    http_client: HttpClient,
    url: str,
    output: Path,
    *,
    expected_size: int | None,
    expected_sha256: str | None = None,
    headers: dict[str, str] | None = None,
    max_bytes: int = 8 * 1024 * 1024 * 1024,
    validator: HttpValidator | None = None,
    retries: int = 0,
    shared_semaphore: threading.Semaphore | None = None,
    recheck: Callable[[], None] | None = None,
) -> dict:
    """Fallback single-request streaming download when upstream does not support HTTP 206 Range."""
    started = time.monotonic()
    dest = Path(output).absolute()
    if dest.exists() or dest.is_symlink():
        raise DownloadError(f"目标已存在，拒绝覆盖: {dest}")
    if not dest.parent.is_dir():
        raise DownloadError(f"目标父目录不存在: {dest.parent}")
    reject_checkpoint_for_fallback(dest)

    bound = max(1, expected_size) if expected_size is not None else max_bytes
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.single-", dir=dest.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        resp = get_with_retries(
            http_client, url, target=tmp_path, headers=headers, max_bytes=bound, validator=validator, retries=retries,
            shared_semaphore=shared_semaphore,
        )
        if resp.rc != 0 or resp.status != 200:
            raise DownloadError(f"直连下载失败：HTTP {resp.status}，code {resp.rc}")
        actual_size = tmp_path.stat().st_size
        if expected_size is not None and actual_size != expected_size:
            raise DownloadError(f"下载大小不符：期望 {expected_size}，实际 {actual_size}")
        downloaded = time.monotonic()
        if recheck is not None:
            recheck()
        rechecked = time.monotonic()
        h = hashlib.sha256()
        with tmp_path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                h.update(block)
        actual_sha = h.hexdigest()
        if expected_sha256 and actual_sha.lower() != expected_sha256.lower():
            raise DownloadError(f"SHA-256 校验失败：期望 {expected_sha256}，实际 {actual_sha}")
        check_batch_cancelled(shared_semaphore)
        reject_checkpoint_for_fallback(dest)
        publish_file(tmp_path, dest)
    finally:
        tmp_path.unlink(missing_ok=True)

    elapsed = time.monotonic() - started
    return {
        "output": str(dest),
        "bytes": actual_size,
        "size_MB": round(actual_size / 1_000_000, 6),
        "sha256": actual_sha,
        "expected_sha256_verified": bool(expected_sha256),
        "seconds_this_run": round(elapsed, 3),
        "concurrency": 1,
        "chunk_mib": None,
        "chunk_mode": "single-stream",
        "storage_mode": "single-stream",
        "new_completed_bytes": actual_size,
        "resumed_bytes": 0,
        "download_MBps": round(actual_size / 1_000_000 / elapsed, 3) if elapsed > 0 else None,
        "download_MiBps": round(actual_size / 1_048_576 / elapsed, 3) if elapsed > 0 else None,
        "mode": "single-stream",
        "timings": {
            "prepare_seconds": 0.0,
            "download_seconds": round(downloaded - started, 3),
            "source_recheck_seconds": round(rechecked - downloaded, 3),
            "merge_verify_seconds": round(started + elapsed - rechecked, 3),
            "cleanup_seconds": 0.0,
        },
    }


class DirectRelay(RelayAdapter):
    name = "direct"

    def __init__(self, http_client: HttpClient) -> None:
        self.http = http_client

    def probe(self, target: SourceTarget) -> ProbeInfo:
        if target.kind != "http":
            raise DownloadError("direct 模块仅支持 HTTP(S) URL")
        size, ranged = probe_http_range(self.http, target.source, headers=target.headers)
        return ProbeInfo(relay=self.name, target=target.source, size=size, ranged=ranged)

    def pull(
        self,
        target: SourceTarget,
        output: Path,
        *,
        chunk_mib: int | None = None,
        concurrency: int = 4,
        retries: int = 2,
        storage_mode: str = "auto",
        shared_semaphore: threading.Semaphore | None = None,
        progress_prefix: str = "",
    ) -> dict:
        if target.kind != "http":
            raise DownloadError("direct 模块仅支持 HTTP(S) URL")
        size, ranged, validator = probe_http_source(
            self.http, target.source, headers=target.headers, retries=retries, shared_semaphore=shared_semaphore,
        )
        if target.expected_size is not None and target.expected_size != size:
            raise DownloadError(f"源大小与清单不一致：清单 {target.expected_size}，实际 {size}")
        headers = validator.pin(target.headers) if validator else target.headers
        if not ranged:
            with shared_semaphore or nullcontext():
                return download_single_stream(
                    self.http,
                    target.source,
                    output,
                    expected_size=size,
                    expected_sha256=target.expected_sha256,
                    headers=headers,
                    validator=validator,
                    retries=retries,
                    shared_semaphore=shared_semaphore,
                )

        eff_chunk_mib, chunk_mode = resolve_chunk_mib(output, size, concurrency, chunk_mib)
        identity = {"relay": self.name, "url": target.source, "size": size}
        if validator:
            identity["http_validator"] = vars(validator)
        return run_chunked_download(
            output=output,
            total_size=size,
            identity=identity,
            fetch_part_direct=lambda _idx, start, end, count, data_path, offset, on_bytes: fetch_http_range_to_offset(
                self.http,
                target.source,
                start=start,
                end=end,
                count=count,
                total_size=size,
                target=data_path,
                target_offset=offset,
                headers=headers,
                validator=validator,
                on_bytes=on_bytes,
            ),
            chunk_mib=eff_chunk_mib,
            chunk_mode=chunk_mode,
            storage_mode=storage_mode,
            concurrency=concurrency,
            retries=retries,
            shared_semaphore=shared_semaphore,
            progress_prefix=progress_prefix,
            get_edge_ip=self.http.current_edge_ip,
            on_retry_rotate=self.http.rotate_edge_ip,
            expected_sha256=target.expected_sha256,
        )
