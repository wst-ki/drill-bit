"""Cloudflare Worker direct streaming proxy relay (cf-proxy, zero R2 storage)."""
from __future__ import annotations

import json
import threading
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from ..client import (
    DownloadError,
    HttpClient,
    HttpValidator,
    fetch_http_range_to_offset,
    probe_http_range,
    probe_http_source,
    resolve_chunk_mib,
    run_chunked_download,
)
from ..source import SourceTarget, validate_base_origin
from .base import ProbeInfo, RelayAdapter
from .direct import download_single_stream


class CfProxyRelay(RelayAdapter):
    name = "cf-proxy"

    def __init__(
        self,
        http_client: HttpClient,
        *,
        worker_url: str,
        token: str,
        allow_http: bool = False,
    ) -> None:
        self.http = http_client
        self.base = validate_base_origin(worker_url, allow_http=allow_http, label="worker-url")
        if not token:
            raise DownloadError("cf-proxy 需要 TRANSIT_TOKEN")
        self.token = token

    def _proxy_url(self, upstream_url: str) -> str:
        return f"{self.base}/proxy?url={quote(upstream_url, safe='')}"

    def _headers(self, target: SourceTarget, validator: HttpValidator | None = None) -> dict[str, str]:
        headers = {"Authorization": f"Bearer {self.token}"}
        upstream = validator.pin(target.headers) if validator else target.headers
        if upstream:
            headers["X-Drill-Upstream-Headers"] = json.dumps(upstream, separators=(",", ":"))
        return headers

    def probe(self, target: SourceTarget) -> ProbeInfo:
        if target.kind != "http":
            raise DownloadError("cf-proxy 仅支持 HTTP(S) URL")
        size, ranged = probe_http_range(
            self.http, self._proxy_url(target.source), headers=self._headers(target)
        )
        return ProbeInfo(
            relay=self.name,
            target=target.source,
            size=size,
            ranged=ranged,
            note="zero R2 storage; Range pass-through",
        )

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
            raise DownloadError("cf-proxy 仅支持 HTTP(S) URL")
        proxy_url = self._proxy_url(target.source)
        headers = self._headers(target)
        size, ranged, validator = probe_http_source(
            self.http, proxy_url, headers=headers, retries=retries, shared_semaphore=shared_semaphore,
        )
        if validator:
            headers = self._headers(target, validator)
        if target.expected_size is not None and target.expected_size != size:
            raise DownloadError(f"源大小与清单不一致：清单 {target.expected_size}，实际 {size}")
        if not ranged:
            with shared_semaphore or nullcontext():
                return download_single_stream(
                    self.http,
                    proxy_url,
                    output,
                    expected_size=size,
                    expected_sha256=target.expected_sha256,
                    headers=headers,
                    validator=validator,
                    retries=retries,
                    shared_semaphore=shared_semaphore,
                )

        eff_chunk_mib, chunk_mode = resolve_chunk_mib(output, size, concurrency, chunk_mib)
        identity = {"relay": self.name, "worker": self.base, "url": target.source, "size": size}
        if validator:
            identity["http_validator"] = vars(validator)
        return run_chunked_download(
            output=output,
            total_size=size,
            identity=identity,
            fetch_part_direct=lambda _idx, start, end, count, data_path, offset, on_bytes: fetch_http_range_to_offset(
                self.http,
                proxy_url,
                start=start,
                end=end,
                count=count,
                total_size=size,
                target=data_path,
                target_offset=offset,
                headers=headers,
                on_bytes=on_bytes,
                validator=validator,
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
