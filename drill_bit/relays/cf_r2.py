"""Cloudflare Worker + R2 sliding-window relay (cf-r2: 128 MiB chunks, <= 5 GiB peak, delete on consume)."""
from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Callable

from ..client import (
    DownloadError,
    HttpClient,
    _RetryablePartError,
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
        if max_inflight_gib <= 0 or max_inflight_gib > 9.5:
            raise DownloadError("max_inflight_gib 建议保持在 (0, 9.5] 内（默认 5.0 GiB 以防超出 R2 10 GB 免费额度）")
        self.token = token
        self.max_inflight_gib = max_inflight_gib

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
        if not isinstance(plan, dict) or not plan.get("job_id") or not isinstance(plan.get("size"), int):
            raise DownloadError("cf-r2 计划字段缺失")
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
            self.http.request(
                f"{self.base}/transfer/{job_id}",
                method="DELETE",
                headers=self._auth_headers(),
            )
        except Exception:
            pass

    def _delete_part(self, job_id: str, index: int) -> None:
        try:
            self.http.request(
                f"{self.base}/transfer/{job_id}/part/{index}",
                method="DELETE",
                headers=self._auth_headers(),
            )
        except Exception:
            pass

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
        job_id = str(plan["job_id"])
        ranged = bool(plan.get("ranged", True))
        if target.expected_size is not None and target.expected_size != size:
            raise DownloadError(f"源大小与清单不一致：清单 {target.expected_size}，实际 {size}")
        if not ranged:
            raise DownloadError("上游不支持 HTTP 206 Range，无法走 cf-r2 分块；请改用 --relay cf-proxy 或 colab-rclone")

        eff_chunk_mib, chunk_mode = resolve_chunk_mib(output, size, concurrency, chunk_mib)
        if chunk_mib is None:
            max_r2_chunk_mib = max(1, int(self.max_inflight_gib * 1024))
            eff_chunk_mib = min(eff_chunk_mib, max_r2_chunk_mib)
        if eff_chunk_mib != initial_chunk_mib:
            plan = self._create_plan(target, eff_chunk_mib)
            job_id = str(plan["job_id"])

        max_inflight_parts = max(1, int((self.max_inflight_gib * 1024) // eff_chunk_mib))
        r2_slots = threading.Semaphore(max_inflight_parts)
        identity = {
            "relay": self.name,
            "worker": self.base,
            "url": target.source,
            "size": size,
            "chunk_mib": eff_chunk_mib,
        }

        def fetch_r2_part_direct(
            index: int,
            _req_start: int,
            _end: int,
            count: int,
            data_path: Path,
            target_offset: int,
            on_bytes: Callable[[int], None] | None,
        ) -> None:
            r2_slots.acquire()
            staged_in_r2 = False
            try:
                stage_payload = {"upstream_headers": target.headers} if target.headers else {}
                post_resp = self.http.request(
                    f"{self.base}/transfer/{job_id}/part/{index}",
                    method="POST",
                    json_payload=stage_payload,
                    headers=self._auth_headers(),
                )
                if post_resp.rc != 0 or post_resp.status != 200:
                    if post_resp.status == 429 or post_resp.status >= 500 or post_resp.rc != 0:
                        raise _RetryablePartError(
                            f"R2 写入分块 {index} 临时失败：HTTP {post_resp.status}，code {post_resp.rc}"
                        )
                    raise DownloadError(f"R2 写入分块 {index} 失败：HTTP {post_resp.status}")
                staged_in_r2 = True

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
                    if get_resp.status == 429 or get_resp.status >= 500 or get_resp.rc != 0:
                        raise _RetryablePartError(
                            f"R2 读取分块 {index} 临时失败：HTTP {get_resp.status}，code {get_resp.rc}"
                        )
                    raise DownloadError(f"R2 读取分块 {index} 失败：HTTP {get_resp.status}")
                if get_resp.bytes_written != count:
                    raise _RetryablePartError(f"R2 分块 {index} 落盘字节数不符（{get_resp.bytes_written}/{count}）")
            finally:
                if staged_in_r2:
                    self._delete_part(job_id, index)
                r2_slots.release()

        return run_chunked_download(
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
            progress_prefix=progress_prefix,
            get_edge_ip=self.http.current_edge_ip,
            on_retry_rotate=self.http.rotate_edge_ip,
            expected_sha256=target.expected_sha256,
            on_complete_cleanup=lambda: self._delete_job(job_id),
        )
