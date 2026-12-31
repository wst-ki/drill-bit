"""OpenList relay module (compatible with OpenList Worker & self-hosted OpenList behind CF)."""
from __future__ import annotations

import json
import threading
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import parse_qs, urljoin, urlsplit

from ..client import (
    DownloadError,
    HttpClient,
    fetch_http_range_to_offset,
    probe_http_source,
    resolve_chunk_mib,
    run_chunked_download,
)
from ..source import SourceTarget, validate_base_origin
from .base import ProbeInfo, RelayAdapter
from .direct import download_single_stream


class OpenListRelay(RelayAdapter):
    name = "openlist"

    def __init__(
        self,
        http_client: HttpClient,
        *,
        base_url: str,
        username: str = "admin",
        password: str | None = None,
        token: str | None = None,
        path_password: str = "",
        allow_http: bool = False,
    ) -> None:
        self.http = http_client
        self.base = validate_base_origin(base_url, allow_http=allow_http, label="openlist-base-url")
        parsed = urlsplit(self.base)
        self.origin = (parsed.scheme, parsed.netloc)
        self.path_password = path_password
        if token:
            self.token = token
        elif password:
            resp = self._api("/api/auth/login", {"username": username, "password": password}, auth=False)
            tok = resp.get("token")
            if not isinstance(tok, str) or not tok or "\n" in tok or "\r" in tok:
                raise DownloadError("OpenList 登录未返回有效 token")
            self.token = tok
        else:
            raise DownloadError("openlist 模块需要密码或 API token")

    def _api(self, route: str, payload: dict, *, auth: bool = True) -> dict:
        headers = {"Authorization": self.token} if auth else {}
        resp = self.http.request(self.base + route, method="POST", json_payload=payload, headers=headers)
        if resp.rc != 0 or resp.status != 200 or not resp.data:
            raise DownloadError(f"OpenList {route} 失败：HTTP {resp.status}，code {resp.rc}")
        try:
            body = json.loads(resp.data)
            if not isinstance(body, dict):
                raise DownloadError("OpenList API 响应格式不符")
            if body.get("code") != 200 or not isinstance(body.get("data"), dict):
                code = body.get("code")
                raise DownloadError(f"OpenList {route} 返回异常 code={code if type(code) is int else 'invalid'}")
            return body["data"]
        except (ValueError, TypeError) as exc:
            raise DownloadError("OpenList API 响应格式不符") from exc

    def _resolve_source(self, path: str) -> tuple[dict, str]:
        data = self._api("/api/fs/get", {"path": path, "password": self.path_password})
        if (data.get("is_dir") is not False or type(data.get("size")) is not int or not 0 <= data["size"] < 2**64
                or not isinstance(data.get("modified"), str) or not data["modified"].strip()):
            raise DownloadError("OpenList 路径必须是有效文件（不能是目录）")
        raw_url = data.get("raw_url")
        if (not isinstance(raw_url, str) or "\\" in raw_url or any(ord(c) < 32 for c in raw_url)):
            raise DownloadError("OpenList raw_url 无效")
        try:
            signed_url = urljoin(self.base + "/", raw_url)
            parsed = urlsplit(signed_url)
        except ValueError as exc:
            raise DownloadError("OpenList raw_url 无效") from exc
        if (
            (parsed.scheme, parsed.netloc) != self.origin
            or not parsed.path.startswith(("/api/p/", "/p/"))
            or not parse_qs(parsed.query).get("sign")
            or parsed.username
            or parsed.password
        ):
            raise DownloadError("需要同源且带签名的 OpenList /api/p/ 或 /p/ 下载链接；请核对挂载配置")
        meta = {"relay": self.name, "base_url": self.base, "path": path, "size": data["size"], "modified": data["modified"]}
        return meta, signed_url

    def inspect(self, path: str) -> dict:
        data = self._api("/api/fs/get", {"path": path, "password": self.path_password})
        return {k: data[k] for k in ("name", "size", "is_dir", "modified", "created") if k in data}

    def list_directory(self, path: str, *, page: int = 1, per_page: int = 50) -> dict:
        if page < 1 or not 1 <= per_page <= 200:
            raise DownloadError("目录查询需 page>=1，per_page 在 1..200 之间")
        data = self._api(
            "/api/fs/list",
            {"path": path, "password": self.path_password, "page": page, "per_page": per_page},
        )
        content = data.get("content") or []
        if not isinstance(content, list):
            raise DownloadError("OpenList 目录响应格式不符")
        return {
            "path": path,
            "page": page,
            "per_page": per_page,
            "total": data.get("total"),
            "content": [
                {k: item[k] for k in ("name", "size", "is_dir", "modified", "created") if isinstance(item, dict) and k in item}
                for item in content
            ],
        }

    def probe(self, target: SourceTarget) -> ProbeInfo:
        if target.kind != "openlist":
            raise DownloadError("openlist 模块需要以 '/' 开头的 OpenList 挂载路径")
        meta, url = self._resolve_source(target.source)
        size, ranged, _ = probe_http_source(self.http, url)
        if meta["size"] != size:
            raise DownloadError("OpenList 元数据与签名链接的大小不一致")
        return ProbeInfo(
            relay=self.name,
            target=target.source,
            size=size,
            ranged=ranged,
            note="signed same-origin /api/p/ or /p/ link",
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
        if target.kind != "openlist":
            raise DownloadError("openlist 模块需要以 '/' 开头的 OpenList 挂载路径")
        metadata, signed_url = self._resolve_source(target.source)
        size = metadata["size"]
        if target.expected_size is not None and target.expected_size != size:
            raise DownloadError(f"文件大小与清单不一致：清单 {target.expected_size}，实际 {size}")
        source_size, ranged, validator = probe_http_source(
            self.http, signed_url, retries=retries, shared_semaphore=shared_semaphore,
        )
        if size != source_size:
            raise DownloadError("OpenList 元数据与签名链接的大小不一致")

        def recheck() -> None:
            if self._resolve_source(target.source)[0] != metadata:
                raise DownloadError("OpenList 下载前后源元数据发生变化，拒绝交付")

        # The signed link can expire. Only stable file metadata belongs in a checkpoint.
        headers = validator.pin({}) if validator else {}
        if not ranged:
            with shared_semaphore or nullcontext():
                return download_single_stream(
                    self.http, signed_url, output, expected_size=size, expected_sha256=target.expected_sha256,
                    headers=headers, validator=validator, retries=retries, shared_semaphore=shared_semaphore,
                    recheck=recheck,
                )
        identity = dict(metadata)
        if validator:
            identity["http_validator"] = vars(validator)
        eff_chunk_mib, chunk_mode = resolve_chunk_mib(output, size, concurrency, chunk_mib)
        return run_chunked_download(
            output=output,
            total_size=size,
            identity=identity,
            fetch_part_direct=lambda _idx, start, end, count, data_path, offset, on_bytes: fetch_http_range_to_offset(
                self.http,
                signed_url,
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
            recheck_source=recheck,
            expected_sha256=target.expected_sha256,
        )
