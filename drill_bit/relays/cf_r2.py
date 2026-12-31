"""Cloudflare Worker + R2 relay with a shared byte budget and delete on consume."""
from __future__ import annotations

import json
import math
import re
import sys
import threading
import time
from pathlib import Path
from typing import Callable

from ..client import (
    DownloadError,
    HttpClient,
    HttpValidator,
    _RetryablePartError,
    check_batch_cancelled,
    resolve_chunk_mib,
    run_chunked_download,
)
from ..source import SourceTarget, validate_base_origin
from .base import ProbeInfo, RelayAdapter


class CfR2Relay(RelayAdapter):
    name = "cf-r2"

    def __init__(
        self,
        http_client: HttpClient,
        *,
        worker_url: str,
        token: str,
        max_inflight_gib: float = 5.0,
        allow_http: bool = False,
    ) -> None:
        self.http = http_client
        self.base = validate_base_origin(worker_url, allow_http=allow_http, label="worker-url")
        if not token:
            raise DownloadError("cf-r2 需要 TRANSIT_TOKEN")
        if not math.isfinite(max_inflight_gib) or not 1 / 1024 <= max_inflight_gib <= 9.5:
            raise DownloadError("max_inflight_gib 必须在 1 MiB 至 9.5 GiB 之间")
        self.token = token
        self.max_inflight_gib = max_inflight_gib
        # All files in the invocation share one byte budget, even with different chunk sizes.
        self._window = threading.Condition()
        self._capacity_kib = int(max_inflight_gib * 1024 * 1024)
        self._available_kib = self._capacity_kib
        self._cleanup_failed = False

    def _auth_headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"}

    def _create_plan(self, target: SourceTarget, chunk_mib: int) -> dict:
        payload: dict[str, object] = {"url": target.source, "chunk_size_mb": chunk_mib}
        if target.headers:
            payload["upstream_headers"] = target.headers
        resp = self.http.request(
            f"{self.base}/transfer",
            method="POST",
            json_payload=payload,
            headers=self._auth_headers(),
        )
        if resp.rc != 0 or resp.status != 200 or not resp.data:
            raise DownloadError(f"cf-r2 创建任务失败：HTTP {resp.status}，code {resp.rc}")
        try:
            plan = json.loads(resp.data)
        except ValueError as exc:
            raise DownloadError("cf-r2 返回了无效 JSON 计划") from exc
        chunk_bytes = chunk_mib * 1024 * 1024
        if (not isinstance(plan, dict) or not isinstance(plan.get("job_id"), str)
                or not re.fullmatch(r"[a-zA-Z0-9_-]+", plan["job_id"])
                or type(plan.get("size")) is not int or not 0 < plan["size"] < 2**53
                or type(plan.get("ranged")) is not bool or not 1 <= chunk_mib <= 2048
                or type(plan.get("chunk_size")) is not int or plan["chunk_size"] != chunk_bytes
                or type(plan.get("parts")) is not int
                or plan["parts"] != (plan["size"] + chunk_bytes - 1) // chunk_bytes):
            raise DownloadError("cf-r2 计划大小、分块或任务字段无效")
        validator = plan.get("http_validator")
        if validator is not None:
            if (not isinstance(validator, dict) or validator.get("header") not in ("etag", "last-modified")
                    or not isinstance(validator.get("value"), str)
                    or not HttpValidator.from_headers({validator["header"]: validator["value"]})):
                raise DownloadError("cf-r2 计划源版本字段无效")
            plan["http_validator"] = {"header": validator["header"], "value": validator["value"]}
        return plan

    def probe(self, target: SourceTarget) -> ProbeInfo:
        if target.kind != "http":
            raise DownloadError("cf-r2 仅支持 HTTP(S) URL")
        plan = self._create_plan(target, 128)
        ranged = bool(plan.get("ranged", True))
        note = "sliding window R2 transit" if ranged else "upstream lacks HTTP 206 Range; use cf-proxy or colab-rclone"
        return ProbeInfo(
            relay=self.name,
            target=target.source,
            size=int(plan["size"]),
            ranged=ranged,
            note=note,
        )

    def _delete_job(self, job_id: str) -> None:
        try:
            resp = self.http.request(
                f"{self.base}/transfer/{job_id}",
                method="DELETE",
                headers=self._auth_headers(),
            )
            if resp.rc == 0 and resp.status in (200, 204, 404):
                return
        except (DownloadError, OSError):
            pass
        print("警告：未确认 R2 任务清理结果，请检查中转存储", file=sys.stderr)

    def _delete_part(self, job_id: str, index: int) -> bool:
        for _ in range(2):
            try:
                resp = self.http.request(
                    f"{self.base}/transfer/{job_id}/part/{index}",
                    method="DELETE",
                    headers=self._auth_headers(),
                )
                if resp.rc == 0 and resp.status in (200, 204, 404):
                    return True
            except (DownloadError, OSError):
                pass
        return False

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
            raise DownloadError("cf-r2 仅支持 HTTP(S) URL")
        initial_chunk_mib = chunk_mib if chunk_mib is not None else 128
        plan = self._create_plan(target, initial_chunk_mib)
        size = int(plan["size"])
        ranged = plan["ranged"]
        if target.expected_size is not None and target.expected_size != size:
            raise DownloadError(f"源大小与清单不一致：清单 {target.expected_size}，实际 {size}")
        if not ranged:
            raise DownloadError("上游不支持 HTTP 206 Range，无法走 cf-r2 分块；请改用 --relay cf-proxy 或 colab-rclone")

        eff_chunk_mib, chunk_mode = resolve_chunk_mib(output, size, concurrency, chunk_mib)
        if chunk_mib is None:
            max_r2_chunk_mib = max(1, int(self.max_inflight_gib * 1024))
            eff_chunk_mib = min(eff_chunk_mib, max_r2_chunk_mib)
        if min(size, eff_chunk_mib * 1024 * 1024) > self._capacity_kib * 1024:
            raise DownloadError("分块大小超过 R2 驻留上限，请减小 --chunk-mib 或使用 auto")
        if eff_chunk_mib != initial_chunk_mib:
            replacement = self._create_plan(target, eff_chunk_mib)
            if any(plan.get(k) != replacement.get(k) for k in ("size", "ranged", "http_validator")):
                raise DownloadError("cf-r2 调整分块时源版本、大小或 Range 支持已变化")
            plan = replacement
        job_id = plan["job_id"]
        identity = {
            "relay": self.name,
            "worker": self.base,
            "url": target.source,
            "size": size,
            "chunk_mib": eff_chunk_mib,
        }
        if plan.get("http_validator"):
            identity["http_validator"] = plan["http_validator"]

        started = threading.Event()
        stop = threading.Event()

        def fetch_r2_part_direct(
            index: int,
            req_start: int,
            _end: int,
            count: int,
            data_path: Path,
            target_offset: int,
            on_bytes: Callable[[int], None] | None,
        ) -> None:
            if req_start != index * eff_chunk_mib * 1024 * 1024:
                raise DownloadError("R2 只支持完整分块续传，无法按块内偏移读取")
            needed = (count + 1023) // 1024
            with self._window:
                self._window.wait_for(lambda: self._cleanup_failed or self._available_kib >= needed)
                check_batch_cancelled(shared_semaphore)
                if stop.is_set():
                    raise DownloadError("R2 任务已停止，取消等待中的分块")
                if self._cleanup_failed:
                    raise DownloadError("R2 分块清理未确认，已停止后续写入")
                self._available_kib -= needed
            try:
                stage_payload = {"upstream_headers": target.headers} if target.headers else {}
                started.set()
                post_resp = self.http.request(
                    f"{self.base}/transfer/{job_id}/part/{index}",
                    method="POST",
                    json_payload=stage_payload,
                    headers=self._auth_headers(),
                )
                if post_resp.rc != 0 or post_resp.status != 200:
                    if post_resp.status in (408, 429) or post_resp.status >= 500 or post_resp.rc != 0:
                        raise _RetryablePartError(
                            f"R2 写入分块 {index} 临时失败：HTTP {post_resp.status}，code {post_resp.rc}"
                        )
                    raise DownloadError(f"R2 写入分块 {index} 失败：HTTP {post_resp.status}")
                # R2 part endpoint returns full part (HTTP 200), so always stream to chunk start without partial offset persistence.
                get_resp = self.http.request(
                    f"{self.base}/transfer/{job_id}/part/{index}",
                    method="GET",
                    target=data_path,
                    target_offset=target_offset,
                    headers=self._auth_headers(),
                    expected_status=200,
                    max_bytes=count,
                    on_bytes=on_bytes,
                )
                if get_resp.rc != 0 or get_resp.status != 200:
                    if get_resp.status in (408, 429) or get_resp.status >= 500 or get_resp.rc != 0:
                        raise _RetryablePartError(
                            f"R2 读取分块 {index} 临时失败：HTTP {get_resp.status}，code {get_resp.rc}"
                        )
                    raise DownloadError(f"R2 读取分块 {index} 失败：HTTP {get_resp.status}")
                if get_resp.bytes_written != count:
                    raise _RetryablePartError(f"R2 分块 {index} 落盘字节数不符（{get_resp.bytes_written}/{count}）")
            finally:
                cleaned = self._delete_part(job_id, index)
                with self._window:
                    if cleaned:
                        self._available_kib += needed
                    else:
                        self._cleanup_failed = True
                    self._window.notify_all()
                if not cleaned:
                    raise DownloadError(f"未确认 R2 分块 {index} 已清理，已停止后续写入")

        try:
            report = run_chunked_download(
                output=output,
                total_size=size,
                identity=identity,
                fetch_part_direct=fetch_r2_part_direct,
                chunk_mib=eff_chunk_mib,
                chunk_mode=chunk_mode,
                storage_mode=storage_mode,
                concurrency=concurrency,
                retries=retries,
                shared_semaphore=shared_semaphore,
                stop_event=stop,
                progress_prefix=progress_prefix,
                get_edge_ip=self.http.current_edge_ip,
                on_retry_rotate=self.http.rotate_edge_ip,
                expected_sha256=target.expected_sha256,
            )
        finally:
            # Run after all in-flight workers drain, including on an unconfirmed part DELETE.
            cleanup_started = time.monotonic()
            if started.is_set():
                self._delete_job(job_id)
        elapsed = time.monotonic() - cleanup_started
        report["timings"]["cleanup_seconds"] = round(report["timings"]["cleanup_seconds"] + elapsed, 3)
        report["seconds_this_run"] = round(report["seconds_this_run"] + elapsed, 3)
        return report
