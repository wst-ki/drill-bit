"""Source layer: URL validation, batch manifest loading, and auth header building."""
from __future__ import annotations

import json
import os
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Iterable
from urllib.parse import SplitResult, urlsplit

from .config import ConfigError, read_secret


class SourceError(Exception):
    """Raised when a download target or source specification is invalid."""


_RCLONE_REMOTE_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]*$")


def is_rclone_remote_path(raw: str) -> bool:
    """Return True if raw looks like an rclone remote path such as 'onedrive:dir/file.tif'."""
    item = raw.strip()
    if not item or "://" in item or "\\" in item or "\n" in item or "\r" in item:
        return False
    if any(ord(ch) < 32 for ch in item):
        return False
    if ":" not in item:
        return False
    remote, rest = item.split(":", 1)
    if not _RCLONE_REMOTE_RE.match(remote):
        return False
    # Exclude Windows drive paths like C:/Users/...
    if len(remote) == 1 and rest.startswith(("/", "\\")):
        return False
    if not rest or not rest.lstrip("/"):
        return False
    return True


@dataclass(frozen=True)
class SourceTarget:
    """Single downloadable target supplied by the user."""

    kind: str  # "http" | "openlist" | "rclone"
    source: str  # HTTPS URL, absolute OpenList path, or rclone remote:path
    output_name: str | None = None
    expected_size: int | None = None
    expected_sha256: str | None = None
    headers: dict[str, str] = field(default_factory=dict)


def validate_sha256(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-fA-F0-9]{64}", value):
        raise SourceError("SHA-256 必须是 64 位十六进制字符串")
    return value.lower()


def validate_output_name(name: str) -> str:
    if (not isinstance(name, str) or not name.strip() or name in (".", "..")
            or any(c in name for c in "/\\:") or any(ord(c) < 32 for c in name)):
        raise SourceError("output_name 必须是单个有效文件名，不得包含路径")
    return name


def output_name_key(name: str) -> str:
    """Reserve case variants together on platforms with case-insensitive defaults."""
    return name.lower() if os.name == "nt" or sys.platform == "darwin" else name


def _http_parts(value: str, label: str) -> SplitResult:
    try:
        parsed = urlsplit(value)
        if (any(ord(c) < 32 for c in value) or any(c.isspace() for c in parsed.netloc)
                or "\\" in value or parsed.port == 0):
            raise ValueError
    except ValueError as exc:
        raise SourceError(f"{label} 包含无效主机、端口或控制字符") from exc
    return parsed


def validate_url(url: str, *, allow_http: bool = False, label: str = "URL") -> str:
    """Validate that url uses HTTPS (or HTTP when explicitly permitted) without embedded credentials."""
    parsed = _http_parts(url.strip(), label)
    allowed_schemes = ("https", "http") if allow_http else ("https",)
    if parsed.scheme not in allowed_schemes or not parsed.hostname:
        scheme_hint = "HTTP(S)" if allow_http else "HTTPS"
        raise SourceError(f"{label} 必须是有效的 {scheme_hint} 地址")
    if parsed.username is not None or parsed.password is not None:
        raise SourceError(f"{label} 不得在 URL 中内嵌用户名或密码")
    return url.strip()


def validate_base_origin(base_url: str, *, allow_http: bool = False, label: str = "base-url") -> str:
    """Validate a base origin URL (no path, query, fragment, or userinfo)."""
    cleaned = base_url.strip().rstrip("/")
    parsed = _http_parts(cleaned, label)
    allowed_schemes = ("https", "http") if allow_http else ("https",)
    if parsed.scheme not in allowed_schemes or not parsed.hostname:
        scheme_hint = "HTTP(S)" if allow_http else "HTTPS"
        raise SourceError(f"{label} 必须是有效的 {scheme_hint} 域名")
    if (parsed.username is not None or parsed.password is not None
            or parsed.query or parsed.fragment or parsed.path not in ("", "/")):
        raise SourceError(f"{label} 必须是无凭据、无路径与查询参数的根域名")
    return cleaned


def infer_output_name(source: str) -> str:
    """Derive a safe local filename from an HTTP URL, OpenList path, or rclone remote path."""
    if source.startswith("/"):
        name = PurePosixPath(source).name
    elif is_rclone_remote_path(source):
        _, rest = source.strip().split(":", 1)
        name = PurePosixPath(rest.rstrip("/")).name
    else:
        parsed = _http_parts(source, "URL")
        if not parsed.path.strip("/") and parsed.scheme in ("https", "http") and parsed.hostname:
            return "download.bin"
        name = parsed.path.rstrip("/").rsplit("/", 1)[-1]
    if not name or name in (".", "..") or "/" in name or "\\" in name:
        raise SourceError("无法从来源推断安全的文件名，请在清单中指定 output_name")
    return validate_output_name(name)


def build_upstream_headers(
    *,
    bearer_file: Path | None = None,
    bearer_env: str | None = None,
    cookie_file: Path | None = None,
    extra_headers: Iterable[str] = (),
) -> dict[str, str]:
    """Assemble upstream authentication headers from files/env without echoing secrets."""
    headers: dict[str, str] = {}
    try:
        token = read_secret(
            file_path=bearer_file,
            env_name=bearer_env,
            required=False,
            label="源站 Bearer Token",
        )
        if token:
            headers["Authorization"] = f"Bearer {token}"
        cookie = read_secret(
            file_path=cookie_file,
            required=False,
            label="源站 Cookie",
        )
        if cookie:
            headers["Cookie"] = cookie
    except ConfigError as exc:
        raise SourceError(str(exc)) from exc

    for raw in extra_headers:
        if ":" not in raw:
            raise SourceError("自定义请求头格式须为 'Name: Value'")
        key, val = raw.split(":", 1)
        key_clean = key.strip()
        val_clean = val.strip()
        if not key_clean or "\n" in val_clean or "\r" in val_clean:
            raise SourceError("自定义请求头包含非法字符")
        headers[key_clean] = val_clean
    return headers


def load_targets(
    *,
    target: str | None = None,
    list_file: Path | None = None,
    allow_http: bool = False,
    headers: dict[str, str] | None = None,
) -> list[SourceTarget]:
    """Load one target or a batch list (.txt/.urls or JSON manifest)."""
    targets, _ = load_target_batch(target=target, list_file=list_file, allow_http=allow_http, headers=headers)
    return targets


def load_target_batch(
    *,
    target: str | None = None,
    list_file: Path | None = None,
    allow_http: bool = False,
    headers: dict[str, str] | None = None,
) -> tuple[list[SourceTarget], int]:
    """Return the available targets and the number still missing at the staging source."""
    if bool(target) == bool(list_file):
        raise SourceError("请二选一提供单个目标（URL 或 OpenList 路径）或批量清单文件")
    hdrs = dict(headers or {})
    if target is not None:
        return [_parse_single_target(target, allow_http=allow_http, headers=hdrs)], 0

    assert list_file is not None
    expanded = list_file.expanduser()
    if not expanded.is_file():
        raise SourceError(f"清单文件不存在: {expanded}")
    try:
        raw_text = expanded.read_text(encoding="utf-8-sig")
    except UnicodeError as exc:
        raise SourceError("清单必须是 UTF-8 文本") from exc
    stripped = raw_text.lstrip()
    if stripped.startswith("{") or stripped.startswith("["):
        return _parse_json_manifest(raw_text, allow_http=allow_http, headers=hdrs)

    targets: list[SourceTarget] = []
    for line in raw_text.splitlines():
        item = line.strip()
        if not item or item.startswith("#"):
            continue
        targets.append(_parse_single_target(item, allow_http=allow_http, headers=hdrs))
    if not targets:
        raise SourceError(f"清单文件为空: {expanded}")
    return targets, 0


def _parse_single_target(raw: str, *, allow_http: bool, headers: dict[str, str]) -> SourceTarget:
    item = raw.strip()
    if item.startswith("/"):
        return SourceTarget(kind="openlist", source=item, output_name=infer_output_name(item), headers=headers)
    if is_rclone_remote_path(item):
        return SourceTarget(kind="rclone", source=item, output_name=infer_output_name(item), headers=headers)
    url = validate_url(item, allow_http=allow_http)
    return SourceTarget(kind="http", source=url, output_name=infer_output_name(url), headers=headers)


def incomplete_count(payload: object) -> int:
    count = payload.get("incomplete_count", 0) if isinstance(payload, dict) else 0
    if type(count) is not int or not 0 <= count < 2**64:
        raise SourceError("incomplete_count 必须是非负整数")
    return count


def _parse_json_manifest(raw_text: str, *, allow_http: bool, headers: dict[str, str]) -> tuple[list[SourceTarget], int]:
    try:
        payload = json.loads(raw_text)
    except ValueError as exc:
        raise SourceError("JSON 清单解析失败") from exc
    items = payload.get("items") if isinstance(payload, dict) else payload
    if not isinstance(items, list) or not items:
        raise SourceError("JSON 清单必须包含非空 items 列表")

    targets: list[SourceTarget] = []
    for entry in items:
        if isinstance(entry, str):
            targets.append(_parse_single_target(entry, allow_http=allow_http, headers=headers))
            continue
        if not isinstance(entry, dict):
            raise SourceError("JSON 清单元素必须是字符串或对象")
        staged_path = entry.get("staged_path")
        src_url = entry.get("url") or entry.get("source_url")
        if any(entry.get(k) is not None and not isinstance(entry[k], str)
               for k in ("staged_path", "url", "source_url")):
            raise SourceError("清单来源路径必须是字符串")
        if staged_path and staged_path.startswith("/"):
            kind = "openlist"
            src = staged_path
        elif staged_path and is_rclone_remote_path(staged_path):
            kind = "rclone"
            src = staged_path.strip()
        elif src_url:
            kind = "http"
            src = validate_url(src_url, allow_http=allow_http)
        else:
            raise SourceError("JSON 清单条目缺少 url / source_url / staged_path")
        out_name = entry.get("output_name")
        if out_name is None:
            out_name = entry.get("output")
        if out_name is not None:
            out_name = validate_output_name(out_name)
        else:
            out_name = infer_output_name(src)
        size = entry.get("size")
        if size is not None and (type(size) is not int or not 0 <= size < 2**64):
            raise SourceError("清单条目的 size 必须是非负整数")
        sha = entry.get("sha256")
        targets.append(
            SourceTarget(
                kind=kind,
                source=src,
                output_name=out_name,
                expected_size=size,
                expected_sha256=validate_sha256(sha) if sha is not None else None,
                headers=headers,
            )
        )
    return targets, incomplete_count(payload)
