"""Client engine: curl 8.4+ (preferred) with stdlib HTTP fallback, direct offset writes, intra-chunk resume, edge failover, locking, checkpoints, TTY progress, and SHA-256."""
from __future__ import annotations

import hashlib
import http.client
import ipaddress
import json
import os
import re
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator
from urllib.parse import urljoin, urlsplit

if os.name == "nt":
    import msvcrt  # type: ignore[import-not-found]
else:
    import fcntl


class DownloadError(Exception):
    """Raised on transport, range, size-limit, lock, or verification errors."""


RETRYABLE_CURL_CODES = frozenset({5, 6, 7, 16, 18, 28, 35, 52, 55, 56, 92})


def _quoted(value: object) -> str:
    return (
        '"'
        + str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        + '"'
    )


def _normalize_ip(ip_str: str) -> str:
    addr = ipaddress.ip_address(ip_str.strip())
    return f"[{addr}]" if addr.version == 6 else str(addr)


def detect_curl_version() -> tuple[int, int, int] | None:
    """Return installed curl (major, minor, patch) or None if missing."""
    if not shutil.which("curl"):
        return None
    proc = subprocess.run(["curl", "-q", "--version"], text=True, capture_output=True)
    if proc.returncode != 0:
        return None
    match = re.match(r"curl (\d+)\.(\d+)\.(\d+)", proc.stdout)
    if not match:
        return None
    return tuple(int(part) for part in match.groups())  # type: ignore[return-value]


@dataclass
class HttpResponse:
    rc: int
    status: int
    headers: dict[str, str]
    data: bytes | None
    bytes_written: int = 0


def _parse_header_dump_with_status(header_file: Path) -> tuple[int, dict[str, str]]:
    """Parse HTTP status code and headers from the final response block in a curl dump-header file."""
    status = 0
    parsed: dict[str, str] = {}
    if not header_file.exists():
        return status, parsed
    for line in header_file.read_text(errors="replace").splitlines():
        if line.startswith("HTTP/"):
            parsed = {}
            parts = line.split()
            status = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0
        elif ":" in line:
            key, value = line.split(":", 1)
            parsed[key.lower()] = value.strip()
    return status, parsed


def _parse_header_dump(header_file: Path) -> dict[str, str]:
    _, parsed = _parse_header_dump_with_status(header_file)
    return parsed


class HttpClient:
    """Bounded HTTP(S) client using curl >= 8.4.0 when present, with stdlib fallback and edge failover pool."""

    def __init__(
        self,
        *,
        resolve_ip: str | None = None,
        edge_ips: list[str] | None = None,
        timeout: int = 300,
        low_speed_limit: int = 1024,
        low_speed_time: int = 30,
        ca_file: Path | None = None,
        allow_http: bool = False,
        follow_redirects: bool = False,
        engine: str = "auto",
    ) -> None:
        if timeout <= 0:
            raise DownloadError("timeout 必须大于 0")
        if low_speed_limit < 0 or low_speed_time < 0:
            raise DownloadError("low_speed_limit 与 low_speed_time 不得为负数")
        self.timeout = timeout
        self.low_speed_limit = low_speed_limit
        self.low_speed_time = low_speed_time
        self.ca_file = ca_file.expanduser() if ca_file else None
        if self.ca_file and not self.ca_file.is_file():
            raise DownloadError(f"CA 证书文件不存在: {self.ca_file}")
        self.allow_http = allow_http
        self.follow_redirects = follow_redirects

        pool: list[str] = []
        seen: set[str] = set()
        raw_ips: list[str] = []
        if resolve_ip:
            raw_ips.append(resolve_ip)
        if edge_ips:
            raw_ips.extend(edge_ips)
        for item in raw_ips:
            norm = _normalize_ip(item)
            if norm not in seen:
                seen.add(norm)
                pool.append(norm)

        self._edge_lock = threading.Lock()
        self._edge_pool: list[str] = pool
        self._edge_index: int = 0
        self.resolve_ip: str | None = pool[0] if pool else None

        curl_ver = detect_curl_version()
        if engine == "curl":
            if not curl_ver or curl_ver < (8, 4, 0):
                raise DownloadError("显式指定 curl 引擎需要 curl 8.4.0+")
            self.backend = "curl"
        elif engine == "stdlib":
            self.backend = "stdlib"
        elif engine == "auto":
            self.backend = "curl" if (curl_ver and curl_ver >= (8, 4, 0)) else "stdlib"
        else:
            raise DownloadError(f"未知 HTTP 引擎: {engine}")

    def current_edge_ip(self) -> str | None:
        with self._edge_lock:
            if not self._edge_pool:
                return None
            return self._edge_pool[self._edge_index]

    def edge_pool(self) -> list[str]:
        with self._edge_lock:
            return list(self._edge_pool)

    def rotate_edge_ip(self, failed_ip: str | None = None) -> str | None:
        """Advance to next edge IP in pool once per failing IP; returns new active IP or None."""
        norm_failed = _normalize_ip(failed_ip) if failed_ip else None
        with self._edge_lock:
            if len(self._edge_pool) <= 1:
                return None
            current = self._edge_pool[self._edge_index]
            if norm_failed is not None and current != norm_failed:
                return None
            self._edge_index = (self._edge_index + 1) % len(self._edge_pool)
            new_ip = self._edge_pool[self._edge_index]
            self.resolve_ip = new_ip
            return new_ip

    def request(
        self,
        url: str,
        *,
        method: str = "GET",
        json_payload: object | None = None,
        target: Path | None = None,
        target_offset: int | None = None,
        headers: dict[str, str] | None = None,
        byte_range: str | None = None,
        expected_status: int | None = None,
        expected_content_range: str | None = None,
        max_bytes: int = 4 * 1024 * 1024,
        probe_mode: bool = False,
        on_bytes: Callable[[int], None] | None = None,
    ) -> HttpResponse:
        if max_bytes <= 0:
            raise DownloadError("响应大小上限必须大于零")
        if target_offset is not None and target is None:
            raise DownloadError("指定 target_offset 时必须提供 target")
        if target_offset is not None and target_offset < 0:
            raise DownloadError("target_offset 不得为负数")
        if self.backend == "curl":
            return self._request_curl(
                url,
                method=method,
                json_payload=json_payload,
                target=target,
                target_offset=target_offset,
                headers=headers,
                byte_range=byte_range,
                expected_status=expected_status,
                expected_content_range=expected_content_range,
                max_bytes=max_bytes,
                probe_mode=probe_mode,
                on_bytes=on_bytes,
            )
        return self._request_stdlib(
            url,
            method=method,
            json_payload=json_payload,
            target=target,
            target_offset=target_offset,
            headers=headers,
            byte_range=byte_range,
            expected_status=expected_status,
            expected_content_range=expected_content_range,
            max_bytes=max_bytes,
            probe_mode=probe_mode,
            on_bytes=on_bytes,
        )

    def _build_curl_config(
        self,
        url: str,
        *,
        method: str,
        json_payload: object | None,
        headers: dict[str, str] | None,
        byte_range: str | None,
        max_bytes: int,
        probe_mode: bool,
        active_ip: str | None,
    ) -> list[str]:
        parsed = urlsplit(url)
        config = [
            "url = " + _quoted(url),
            f"connect-timeout = {min(10, self.timeout)}",
            f"max-time = {self.timeout}",
            f"max-filesize = {max_bytes}",
            "silent",
            "show-error",
        ]
        if self.follow_redirects:
            config += [
                "location",
                "max-redirs = 10",
            ]
        if not probe_mode and self.low_speed_limit > 0 and self.low_speed_time > 0:
            config += [
                f"speed-limit = {self.low_speed_limit}",
                f"speed-time = {self.low_speed_time}",
            ]
        if active_ip and parsed.hostname:
            port = parsed.port or (80 if parsed.scheme == "http" else 443)
            config.append("resolve = " + _quoted(f"{parsed.hostname}:{port}:{active_ip}"))
        if self.ca_file:
            config.append("cacert = " + _quoted(self.ca_file))
        for key, val in (headers or {}).items():
            config.append("header = " + _quoted(f"{key}: {val}"))
        if json_payload is not None:
            config += [
                f"request = {_quoted(method if method != 'GET' else 'POST')}",
                'header = "Content-Type: application/json"',
                "data-binary = " + _quoted(json.dumps(json_payload)),
            ]
        elif method != "GET":
            config.append("request = " + _quoted(method))
        if byte_range is not None:
            config.append("range = " + _quoted(byte_range))
        return config

    def _request_curl(
        self,
        url: str,
        *,
        method: str,
        json_payload: object | None,
        target: Path | None,
        target_offset: int | None,
        headers: dict[str, str] | None,
        byte_range: str | None,
        expected_status: int | None,
        expected_content_range: str | None,
        max_bytes: int,
        probe_mode: bool = False,
        on_bytes: Callable[[int], None] | None = None,
    ) -> HttpResponse:
        active_ip = self.current_edge_ip()
        config = self._build_curl_config(
            url,
            method=method,
            json_payload=json_payload,
            headers=headers,
            byte_range=byte_range,
            max_bytes=max_bytes,
            probe_mode=probe_mode,
            active_ip=active_ip,
        )
        env = {
            k: v
            for k, v in os.environ.items()
            if k.lower() not in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}
        }
        proto = "http,https" if self.allow_http else "=https"
        with tempfile.TemporaryDirectory(prefix="drill-http-") as scratch:
            header_file = Path(scratch) / "headers"
            if target is not None and target_offset is not None:
                return self._stream_curl_to_offset(
                    config=config,
                    env=env,
                    proto=proto,
                    header_file=header_file,
                    target=Path(target),
                    target_offset=target_offset,
                    expected_status=expected_status,
                    expected_content_range=expected_content_range,
                    max_bytes=max_bytes,
                    on_bytes=on_bytes,
                )

            body = Path(target) if target else Path(scratch) / "body"
            config += [
                "output = " + _quoted(body),
                "dump-header = " + _quoted(header_file),
                'write-out = "%{http_code}"',
            ]
            try:
                proc = subprocess.run(
                    ["curl", "-q", "--noproxy", "*", "--proto", proto, "--proto-redir", proto, "--config", "-"],
                    input="\n".join(config),
                    text=True,
                    capture_output=True,
                    env=env,
                    timeout=self.timeout + 30,
                )
            except subprocess.TimeoutExpired:
                return HttpResponse(rc=28, status=0, headers={}, data=None)
            status = int(proc.stdout) if proc.stdout.strip().isdigit() else 0
            parsed_headers = _parse_header_dump(header_file)
            rc = 0 if (probe_mode and status == 200 and proc.returncode == 63) else proc.returncode
            written = body.stat().st_size if (target is not None and body.exists()) else 0
            data = body.read_bytes() if (target is None and body.exists() and not probe_mode) else None
            if not probe_mode and rc == 0 and expected_status is not None and status == expected_status:
                cl_raw = parsed_headers.get("content-length")
                if cl_raw and cl_raw.isdigit() and (written if target is not None else len(data or b"")) < int(cl_raw):
                    rc = 18
            return HttpResponse(rc=rc, status=status, headers=parsed_headers, data=data, bytes_written=written)

    def _stream_curl_to_offset(
        self,
        *,
        config: list[str],
        env: dict[str, str],
        proto: str,
        header_file: Path,
        target: Path,
        target_offset: int,
        expected_status: int | None,
        expected_content_range: str | None,
        max_bytes: int,
        on_bytes: Callable[[int], None] | None,
    ) -> HttpResponse:
        config = list(config) + [
            "dump-header = " + _quoted(header_file),
        ]
        proc = subprocess.Popen(
            ["curl", "-q", "--noproxy", "*", "--proto", proto, "--proto-redir", proto, "--config", "-"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
        )
        total = 0
        status = 0
        parsed_headers: dict[str, str] = {}
        headers_checked = False
        header_mismatch = False
        fh = None
        try:
            assert proc.stdin is not None and proc.stdout is not None
            proc.stdin.write("\n".join(config).encode("utf-8"))
            proc.stdin.close()
            while True:
                buf = proc.stdout.read(256 * 1024)
                if not buf:
                    break
                if not headers_checked:
                    status, parsed_headers = _parse_header_dump_with_status(header_file)
                    if expected_status is not None and status != expected_status:
                        header_mismatch = True
                        proc.terminate()
                        break
                    if expected_content_range is not None and parsed_headers.get("content-range") != expected_content_range:
                        header_mismatch = True
                        proc.terminate()
                        break
                    headers_checked = True
                    fh = target.open("r+b")
                    fh.seek(target_offset)
                total += len(buf)
                if total > max_bytes:
                    proc.terminate()
                    raise DownloadError(f"响应字节数超过上限 {max_bytes}")
                assert fh is not None
                fh.write(buf)
                if on_bytes is not None:
                    on_bytes(len(buf))
            if fh is not None:
                fh.flush()
                fh.close()
                fh = None
            try:
                rc = proc.wait(timeout=max(5, self.timeout + 30))
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
                rc = 28
        except DownloadError:
            try:
                proc.kill()
                proc.wait(timeout=5)
            except Exception:
                pass
            raise
        finally:
            if fh is not None:
                try:
                    fh.flush()
                    fh.close()
                except Exception:
                    pass
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

        final_status, final_headers = _parse_header_dump_with_status(header_file)
        if final_status:
            status = final_status
        if final_headers:
            parsed_headers = final_headers
        if header_mismatch:
            return HttpResponse(rc=0, status=status, headers=parsed_headers, data=None, bytes_written=0)
        cl_raw = parsed_headers.get("content-length")
        if rc == 0 and cl_raw and cl_raw.isdigit() and total < int(cl_raw):
            rc = 18
        return HttpResponse(rc=rc, status=status, headers=parsed_headers, data=None, bytes_written=total)

    def _request_stdlib(
        self,
        url: str,
        *,
        method: str,
        json_payload: object | None,
        target: Path | None,
        target_offset: int | None,
        headers: dict[str, str] | None,
        byte_range: str | None,
        expected_status: int | None,
        expected_content_range: str | None,
        max_bytes: int,
        probe_mode: bool = False,
        on_bytes: Callable[[int], None] | None = None,
    ) -> HttpResponse:
        allowed_schemes = ("http", "https") if self.allow_http else ("https",)
        orig_parsed = urlsplit(url)
        if orig_parsed.scheme not in allowed_schemes:
            raise DownloadError("不支持的 URL 协议")
        orig_hostname = orig_parsed.hostname or ""
        req_headers = dict(headers or {})
        body_bytes: bytes | None = None
        if json_payload is not None:
            if method == "GET":
                method = "POST"
            req_headers["Content-Type"] = "application/json"
            body_bytes = json.dumps(json_payload).encode("utf-8")
        if byte_range is not None:
            req_headers["Range"] = f"bytes={byte_range}"

        active_ip = self.current_edge_ip()
        ssl_ctx = ssl.create_default_context(cafile=str(self.ca_file) if self.ca_file else None)
        sock_timeout = (
            min(self.timeout, max(1, self.low_speed_time))
            if (not probe_mode and self.low_speed_limit > 0 and self.low_speed_time > 0)
            else self.timeout
        )
        deadline = time.monotonic() + self.timeout
        current_url = url
        redirects_followed = 0
        max_redirects = 10

        while True:
            parsed = urlsplit(current_url)
            if parsed.scheme not in allowed_schemes:
                raise DownloadError("不支持的 URL 协议")
            host = parsed.hostname or ""
            port = parsed.port or (80 if parsed.scheme == "http" else 443)
            connect_host = active_ip.strip("[]") if (active_ip and host == orig_hostname) else host
            path_with_query = parsed.path or "/"
            if parsed.query:
                path_with_query += "?" + parsed.query
            hop_headers = {k: v for k, v in req_headers.items() if k.lower() != "host"}
            hop_headers["Host"] = parsed.netloc

            conn: http.client.HTTPConnection | None = None
            resp_status = 0
            resp_headers: dict[str, str] = {}
            total = 0
            try:
                if parsed.scheme == "https":
                    conn = _SNIHTTPSConnection(
                        connect_host,
                        port=port,
                        timeout=sock_timeout,
                        context=ssl_ctx,
                        sni_hostname=host,
                    )
                else:
                    conn = http.client.HTTPConnection(connect_host, port=port, timeout=sock_timeout)

                conn.request(method, path_with_query, body=body_bytes, headers=hop_headers)
                resp = conn.getresponse()
                resp_status = resp.status
                resp_headers = {k.lower(): v.strip() for k, v in resp.getheaders()}

                if (
                    self.follow_redirects
                    and resp_status in (301, 302, 303, 307, 308)
                    and resp_headers.get("location")
                ):
                    redirects_followed += 1
                    if redirects_followed > max_redirects:
                        raise DownloadError("重定向次数超过上限（10）")
                    next_url = urljoin(current_url, resp_headers["location"])
                    next_parsed = urlsplit(next_url)
                    if next_parsed.scheme not in allowed_schemes:
                        raise DownloadError("不支持的 URL 协议")
                    next_port = next_parsed.port or (80 if next_parsed.scheme == "http" else 443)
                    if (next_parsed.scheme, next_parsed.hostname, next_port) != (parsed.scheme, host, port):
                        req_headers = {
                            k: v
                            for k, v in req_headers.items()
                            if k.lower() not in {"authorization", "cookie"}
                        }
                    if resp_status == 303 or (resp_status in (301, 302) and method == "POST"):
                        method = "GET"
                        body_bytes = None
                        req_headers = {k: v for k, v in req_headers.items() if k.lower() != "content-type"}
                    current_url = next_url
                    continue

                if probe_mode and resp.status == 200:
                    return HttpResponse(rc=0, status=200, headers=resp_headers, data=None)

                # Guard direct offset writes so unexpected status or Content-Range bodies never corrupt data.downloading.
                if target_offset is not None:
                    if expected_status is not None and resp.status != expected_status:
                        return HttpResponse(rc=0, status=resp.status, headers=resp_headers, data=None, bytes_written=0)
                    if expected_content_range is not None and resp_headers.get("content-range") != expected_content_range:
                        return HttpResponse(rc=0, status=resp.status, headers=resp_headers, data=None, bytes_written=0)

                cl_raw = resp_headers.get("content-length")
                expected_len = int(cl_raw) if (cl_raw and cl_raw.isdigit()) else None
                if expected_len is not None and expected_len > max_bytes:
                    raise DownloadError(f"响应长度 {expected_len} 超过上限 {max_bytes}")

                window_bytes = 0
                window_started = time.monotonic()
                chunks: list[bytes] = []

                def _read_bounded() -> bytes:
                    nonlocal total, window_bytes, window_started
                    if time.monotonic() > deadline:
                        raise TimeoutError("request deadline exceeded")
                    buf = resp.read(256 * 1024)
                    if not buf:
                        return b""
                    total += len(buf)
                    if total > max_bytes:
                        raise DownloadError(f"响应字节数超过上限 {max_bytes}")
                    if not probe_mode and self.low_speed_limit > 0 and self.low_speed_time > 0:
                        window_bytes += len(buf)
                        elapsed_win = time.monotonic() - window_started
                        if elapsed_win >= self.low_speed_time:
                            if window_bytes / elapsed_win < self.low_speed_limit:
                                raise TimeoutError("low speed stall detected")
                            window_bytes = 0
                            window_started = time.monotonic()
                    return buf

                if target is not None:
                    if target_offset is not None:
                        with Path(target).open("r+b") as handle:
                            handle.seek(target_offset)
                            while True:
                                buf = _read_bounded()
                                if not buf:
                                    break
                                handle.write(buf)
                                if on_bytes is not None:
                                    on_bytes(len(buf))
                            handle.flush()
                    else:
                        with Path(target).open("wb") as handle:
                            while True:
                                buf = _read_bounded()
                                if not buf:
                                    break
                                handle.write(buf)
                                if on_bytes is not None:
                                    on_bytes(len(buf))
                            handle.flush()
                    rc = 18 if (not probe_mode and expected_len is not None and total < expected_len) else 0
                    return HttpResponse(rc=rc, status=resp_status, headers=resp_headers, data=None, bytes_written=total)

                while True:
                    buf = _read_bounded()
                    if not buf:
                        break
                    chunks.append(buf)
                rc = 18 if (not probe_mode and expected_len is not None and total < expected_len) else 0
                return HttpResponse(rc=rc, status=resp_status, headers=resp_headers, data=b"".join(chunks), bytes_written=total)
            except DownloadError:
                raise
            except (OSError, TimeoutError, socket.error, http.client.HTTPException, ssl.SSLError):
                return HttpResponse(
                    rc=28,
                    status=resp_status,
                    headers=resp_headers,
                    data=None,
                    bytes_written=total,
                )
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass


class _SNIHTTPSConnection(http.client.HTTPSConnection):
    """HTTPSConnection connecting to an override IP while preserving TLS SNI hostname."""

    def __init__(self, host: str, *, sni_hostname: str, **kwargs: object) -> None:
        super().__init__(host, **kwargs)  # type: ignore[arg-type]
        self._sni_hostname = sni_hostname

    def connect(self) -> None:
        sock = socket.create_connection((self.host, self.port), self.timeout, self.source_address)
        if self._tunnel_host:
            self.sock = sock
            self._tunnel()
        self.sock = self._context.wrap_socket(sock, server_hostname=self._sni_hostname)


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def sha256_file_range(path: Path, offset: int, count: int) -> str:
    """Compute SHA-256 hex digest of byte range [offset, offset+count) in a file."""
    digest = hashlib.sha256()
    remaining = count
    with path.open("rb") as stream:
        stream.seek(offset)
        while remaining > 0:
            block = stream.read(min(1024 * 1024, remaining))
            if not block:
                raise DownloadError(f"读取分块校验数据提前结束（offset={offset}, 剩余 {remaining}）")
            digest.update(block)
            remaining -= len(block)
    return digest.hexdigest()


def save_json_atomic(path: Path, state: dict) -> None:
    """Atomically write checkpoint state, refusing symlinks."""
    tmp = path.with_suffix(".tmp")
    if tmp.is_symlink() or path.is_symlink():
        raise DownloadError("checkpoint 文件不得为软链接")
    with tmp.open("w", encoding="utf-8") as stream:
        json.dump(state, stream, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


@contextmanager
def _exclusive_lock(lock_path: Path) -> Iterator[None]:
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(lock_path, flags, 0o600)
    with os.fdopen(fd, "r+b") as lock_file:
        if os.name == "nt":
            try:
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                raise DownloadError("同一目标已有下载进程") from None
            try:
                yield
            finally:
                lock_file.seek(0)
                try:
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
        else:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise DownloadError("同一目标已有下载进程") from None
            yield


def choose_adaptive_chunk_mib(total_size: int, concurrency: int) -> int:
    """Deterministically choose chunk size in MiB based on total byte size and concurrency."""
    mib = 1024 * 1024
    if total_size <= 8 * mib:
        return 8
    slots = max(1, min(int(concurrency), 16))
    for tier in (128, 64, 32, 16, 8, 4):
        if total_size >= tier * slots * mib:
            return max(tier, 8) if total_size >= 16 * mib else tier
    return 4


def detect_existing_checkpoint_chunk_mib(output: Path, total_size: int) -> int | None:
    """Inspect existing .drill-parts/state.json (if any) to preserve chunk size on resume."""
    dest = Path(output).absolute()
    folder = dest.parent / f".{dest.name}.drill-parts"
    if folder.is_symlink() or not folder.is_dir():
        return None
    manifest_path = folder / "state.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        return None
    try:
        state = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(state, dict):
        return None
    if state.get("version") != 1 or state.get("size") != total_size:
        return None
    chunk_bytes = state.get("chunk_bytes")
    mib = 1024 * 1024
    if (
        isinstance(chunk_bytes, int)
        and not isinstance(chunk_bytes, bool)
        and chunk_bytes > 0
        and chunk_bytes % mib == 0
    ):
        chunk_mib = chunk_bytes // mib
        if 1 <= chunk_mib <= 2048:
            return chunk_mib
    return None


def resolve_chunk_mib(
    output: Path,
    total_size: int,
    concurrency: int,
    requested_chunk_mib: int | None,
) -> tuple[int, str]:
    """Resolve effective (chunk_mib, chunk_mode) honoring explicit values and existing checkpoints."""
    if requested_chunk_mib is not None:
        return requested_chunk_mib, "fixed"
    existing = detect_existing_checkpoint_chunk_mib(output, total_size)
    if existing is not None:
        return existing, "auto"
    return choose_adaptive_chunk_mib(total_size, concurrency), "auto"


def parse_content_range(header_val: str | None) -> tuple[int, int, int] | None:
    """Parse 'bytes START-END/TOTAL' header."""
    if not header_val:
        return None
    match = re.match(r"^bytes\s+(\d+)-(\d+)/(\d+)$", header_val.strip())
    if not match:
        return None
    start, end, total = (int(x) for x in match.groups())
    if end < start or total <= 0:
        return None
    return start, end, total


def probe_http_range(
    http_client: HttpClient,
    url: str,
    *,
    headers: dict[str, str] | None = None,
) -> tuple[int, bool]:
    """Probe total byte size and HTTP 206 Range support using a 1-byte Range request."""
    resp = http_client.request(url, headers=headers, byte_range="0-0", max_bytes=64 * 1024, probe_mode=True)
    if resp.rc != 0 or resp.status not in (200, 206):
        raise DownloadError(f"源探测失败：HTTP {resp.status}，curl/net {resp.rc}")
    if resp.status == 206:
        parsed = parse_content_range(resp.headers.get("content-range"))
        if parsed:
            return parsed[2], True
    cl = resp.headers.get("content-length")
    if cl and cl.isdigit() and int(cl) > 0:
        return int(cl), False
    raise DownloadError("源未返回总大小（Content-Range / Content-Length）")


def _safe_print(msg: str, *, stream: object | None = None, end: str = "\n") -> None:
    """Print status/progress without crashing on non-UTF-8 consoles such as Windows cp1252."""
    out = sys.stdout if stream is None else stream
    try:
        print(msg, file=out, end=end, flush=True)  # type: ignore[arg-type]
    except UnicodeEncodeError:
        enc = getattr(out, "encoding", None) or "utf-8"
        safe_msg = msg.encode(enc, errors="replace").decode(enc, errors="replace")
        print(safe_msg, file=out, end=end, flush=True)  # type: ignore[arg-type]


def _retryable_failure(rc: int, status: int) -> bool:
    return status == 429 or status >= 500 or rc in RETRYABLE_CURL_CODES


def _format_eta(seconds: float) -> str:
    if seconds < 0 or seconds == float("inf"):
        return "--"
    secs = int(round(seconds))
    if secs < 60:
        return f"{secs}s"
    mins, rem_s = divmod(secs, 60)
    if mins < 60:
        return f"{mins}m{rem_s:02d}s"
    hrs, rem_m = divmod(mins, 60)
    return f"{hrs}h{rem_m:02d}m"


class _ProgressTracker:
    """Throttled single-line pure-ASCII TTY progress bar rendered to stderr."""

    def __init__(
        self,
        *,
        total_size: int,
        total_parts: int,
        initial_done_bytes: int,
        initial_done_parts: int,
        enabled: bool,
        get_edge_ip: Callable[[], str | None] | None = None,
    ) -> None:
        self.total_size = max(1, total_size)
        self.total_parts = total_parts
        self.initial_done_bytes = initial_done_bytes
        self.done_parts = initial_done_parts
        self.enabled = enabled
        self.get_edge_ip = get_edge_ip
        self.live_bytes = 0
        self.started = time.monotonic()
        self.last_render = 0.0
        self._lock = threading.Lock()
        self._line_active = False

    def add_bytes(self, delta: int) -> None:
        if delta <= 0:
            return
        with self._lock:
            self.live_bytes += delta
            if self.enabled:
                now = time.monotonic()
                if now - self.last_render >= 0.2:
                    self._render_locked(now, final=False)

    def sub_bytes(self, delta: int) -> None:
        if delta <= 0:
            return
        with self._lock:
            self.live_bytes = max(0, self.live_bytes - delta)

    def set_done_parts(self, done_parts: int, done_bytes: int) -> None:
        with self._lock:
            self.done_parts = done_parts
            if done_bytes > self.initial_done_bytes + self.live_bytes:
                self.live_bytes = done_bytes - self.initial_done_bytes
            if self.enabled:
                self._render_locked(time.monotonic(), final=False)

    def clear_line(self) -> None:
        with self._lock:
            if self.enabled and self._line_active:
                _safe_print("\r\x1b[2K", stream=sys.stderr, end="")
                self._line_active = False

    def finish(self) -> None:
        with self._lock:
            if self.enabled:
                self._render_locked(time.monotonic(), final=True)
                _safe_print("", stream=sys.stderr)
                self._line_active = False

    def _render_locked(self, now: float, *, final: bool) -> None:
        self.last_render = now
        done_bytes = min(self.total_size, self.initial_done_bytes + self.live_bytes)
        frac = done_bytes / self.total_size
        pct = frac * 100.0
        bar_w = 20
        filled = int(round(frac * bar_w))
        if filled >= bar_w:
            bar = "=" * bar_w
        elif filled > 0:
            bar = "=" * (filled - 1) + ">" + " " * (bar_w - filled)
        else:
            bar = " " * bar_w
        elapsed = max(now - self.started, 0.001)
        rate_bps = self.live_bytes / elapsed
        rate_mibps = rate_bps / 1_048_576
        remaining = max(0, self.total_size - done_bytes)
        eta = _format_eta(remaining / rate_bps) if rate_bps > 1 else "--"
        if final:
            eta = "0s"
        ip = self.get_edge_ip() if self.get_edge_ip is not None else None
        ip_seg = f" | IP {ip.strip('[]')}" if ip else ""
        line = (
            f"\r\x1b[2K[{bar}] {pct:5.1f}% | "
            f"{done_bytes / 1_048_576:.1f}/{self.total_size / 1_048_576:.1f} MiB | "
            f"{rate_mibps:.1f} MiB/s | ETA {eta} | "
            f"{self.done_parts}/{self.total_parts} parts{ip_seg}"
        )
        _safe_print(line, stream=sys.stderr, end="")
        self._line_active = True


class _RetryablePartError(Exception):
    """Internal retryable signal inside run_chunked_download."""

    def __init__(self, message: str, *, written_bytes: int = 0) -> None:
        super().__init__(message)
        self.written_bytes = max(0, int(written_bytes))


PartFetcher = Callable[[int, int, int, int, Path], None]
DirectPartFetcher = Callable[[int, int, int, int, Path, int, Callable[[int], None] | None], None]
RecheckFn = Callable[[], dict | None]
CleanupFn = Callable[[], None]


def _preallocate_file(path: Path, total_size: int) -> None:
    if path.is_symlink():
        raise DownloadError("暂存数据文件不得为软链接")
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "r+b") as fh:
        fh.truncate(total_size)
        fh.flush()


def _copy_pending_to_offset(pending: Path, data_path: Path, offset: int, expected_count: int) -> None:
    if not pending.is_file() or pending.stat().st_size != expected_count:
        raise DownloadError(f"分块落盘字节数不符（期望 {expected_count}）")
    with pending.open("rb") as src, data_path.open("r+b") as dst:
        dst.seek(offset)
        for block in iter(lambda: src.read(1024 * 1024), b""):
            dst.write(block)
        dst.flush()


def run_chunked_download(
    *,
    output: Path,
    total_size: int,
    identity: dict,
    fetch_part: PartFetcher | None = None,
    fetch_part_direct: DirectPartFetcher | None = None,
    chunk_mib: int = 128,
    chunk_mode: str = "fixed",
    storage_mode: str = "auto",
    concurrency: int = 4,
    retries: int = 2,
    shared_semaphore: threading.Semaphore | None = None,
    progress_prefix: str = "",
    get_edge_ip: Callable[[], str | None] | None = None,
    on_retry_rotate: Callable[[str | None], str | None] | None = None,
    recheck_source: RecheckFn | None = None,
    expected_sha256: str | None = None,
    on_complete_cleanup: CleanupFn | None = None,
) -> dict:
    """Concurrent chunked download with direct-offset writes (1x disk), intra-chunk resume, edge failover, and SHA-256 verification."""
    if total_size <= 0:
        raise DownloadError("目标文件大小必须大于 0")
    if not 1 <= chunk_mib <= 2048 or not 1 <= concurrency <= 16 or not 0 <= retries <= 5:
        raise DownloadError("分块、并发或重试参数超出安全范围")
    if fetch_part is None and fetch_part_direct is None:
        raise DownloadError("未提供分块拉取函数")
    if storage_mode not in ("auto", "direct", "parts"):
        raise DownloadError(f"不支持的 storage_mode: {storage_mode}")

    operation_started = time.monotonic()
    dest = Path(output).absolute()
    if dest.exists() or dest.is_symlink():
        raise DownloadError(f"目标已存在，拒绝覆盖: {dest}")
    if not dest.parent.is_dir():
        raise DownloadError(f"目标父目录不存在: {dest.parent}")

    chunk_bytes = chunk_mib * 1024 * 1024
    ranges = [
        (start, min(start + chunk_bytes, total_size) - 1)
        for start in range(0, total_size, chunk_bytes)
    ]

    folder = dest.parent / f".{dest.name}.drill-parts"
    if folder.is_symlink():
        raise DownloadError("checkpoint 目录不得为软链接")
    folder.mkdir(mode=0o700, exist_ok=True)
    if os.name != "nt":
        st = folder.stat()
        if st.st_uid != os.getuid() or st.st_mode & 0o077:
            raise DownloadError("checkpoint 目录必须归当前用户所有且权限为 700")

    with _exclusive_lock(folder / "lock"):
        manifest_path = folder / "state.json"
        if manifest_path.is_symlink():
            raise DownloadError("checkpoint state.json 不得为软链接")
        expected_meta = {"version": 1, "identity": identity, "size": total_size, "chunk_bytes": chunk_bytes}
        if manifest_path.exists():
            state = json.loads(manifest_path.read_text(encoding="utf-8"))
            if any(state.get(k) != v for k, v in expected_meta.items()):
                raise DownloadError("源元数据或分块参数已变化，拒绝接管旧 checkpoint；请使用新输出路径")
            existing_storage = state.get("storage") or "parts"
            if storage_mode != "auto" and existing_storage != storage_mode:
                raise DownloadError(
                    f"旧 checkpoint 存储模式为 {existing_storage}，与请求的 {storage_mode} 不符；请使用 --storage-mode auto"
                )
            eff_storage = str(existing_storage)
        else:
            existing = {p.name for p in folder.iterdir()}
            if existing != {"lock"}:
                raise DownloadError("checkpoint 目录包含未知文件，拒绝接管")
            eff_storage = "direct" if storage_mode == "auto" else storage_mode
            state = dict(expected_meta, completed={})
            if eff_storage == "direct":
                state["storage"] = "direct"
                state["partial"] = {}
            save_json_atomic(manifest_path, state)

        if eff_storage == "direct":
            state.setdefault("partial", {})
            data_path = folder / "data.downloading"
            if data_path.is_symlink():
                raise DownloadError("暂存数据文件不得为软链接")
            if data_path.exists():
                if not data_path.is_file() or data_path.stat().st_size != total_size:
                    raise DownloadError("data.downloading 大小与源元数据不符，拒绝接管")
            else:
                _preallocate_file(data_path, total_size)
        else:
            data_path = folder / "data.downloading"

        initial_done_parts = len(state.get("completed", {}))
        initial_done_bytes = sum(int(v.get("bytes", 0)) for v in state.get("completed", {}).values())
        if eff_storage == "direct":
            for k, v in (state.get("partial") or {}).items():
                if k not in state.get("completed", {}) and isinstance(v, dict):
                    w = int(v.get("written", 0))
                    if w > 0:
                        initial_done_bytes += w

        tty_progress = sys.stderr.isatty() and not progress_prefix
        tracker = _ProgressTracker(
            total_size=total_size,
            total_parts=len(ranges),
            initial_done_bytes=initial_done_bytes,
            initial_done_parts=initial_done_parts,
            enabled=tty_progress,
            get_edge_ip=get_edge_ip,
        )

        mutex = threading.Lock()
        stop = threading.Event()
        transfer_started = time.monotonic()
        new_completed_bytes = 0
        slot_sem = shared_semaphore or threading.Semaphore(concurrency)

        def worker(index: int) -> None:
            nonlocal new_completed_bytes
            start, end = ranges[index]
            count = end - start + 1
            final = folder / f"{index:06d}.part"
            pending = folder / f"{index:06d}.pending"
            if eff_storage == "parts" and (final.is_symlink() or pending.is_symlink()):
                raise DownloadError("分块文件不得为软链接")

            with mutex:
                rec = state["completed"].get(str(index))
                resume_offset = 0
                if eff_storage == "direct":
                    p_rec = (state.get("partial") or {}).get(str(index))
                    if isinstance(p_rec, dict):
                        raw_w = int(p_rec.get("written", 0))
                        if 0 < raw_w < count:
                            resume_offset = raw_w
            if eff_storage == "direct":
                if rec and int(rec.get("bytes", 0)) == count:
                    return
            else:
                if rec and final.is_file() and final.stat().st_size == count:
                    return

            if not slot_sem.acquire(timeout=0.5):
                while not stop.is_set():
                    if slot_sem.acquire(timeout=0.5):
                        break
                else:
                    return
            try:
                for attempt in range(retries + 1):
                    if stop.is_set():
                        return
                    attempt_ip = get_edge_ip() if get_edge_ip is not None else None
                    attempt_streamed = 0

                    def _on_bytes(n: int) -> None:
                        nonlocal attempt_streamed
                        attempt_streamed += n
                        tracker.add_bytes(n)

                    try:
                        if eff_storage == "direct":
                            if fetch_part_direct is not None:
                                req_start = start + resume_offset
                                req_count = count - resume_offset
                                fetch_part_direct(
                                    index,
                                    req_start,
                                    end,
                                    req_count,
                                    data_path,
                                    req_start,
                                    _on_bytes,
                                )
                            else:
                                assert fetch_part is not None
                                pending.unlink(missing_ok=True)
                                try:
                                    fetch_part(index, start, end, count, pending)
                                    _copy_pending_to_offset(pending, data_path, start, count)
                                    _on_bytes(count)
                                finally:
                                    pending.unlink(missing_ok=True)
                        else:
                            pending.unlink(missing_ok=True)
                            if fetch_part is not None:
                                fetch_part(index, start, end, count, pending)
                            else:
                                assert fetch_part_direct is not None
                                with pending.open("wb") as fh:
                                    fh.truncate(count)
                                fetch_part_direct(index, start, end, count, pending, 0, _on_bytes)
                    except _RetryablePartError as exc:
                        if eff_storage == "direct" and exc.written_bytes > 0 and (resume_offset + exc.written_bytes) < count:
                            resume_offset += exc.written_bytes
                            with mutex:
                                state.setdefault("partial", {})[str(index)] = {"written": resume_offset}
                                save_json_atomic(manifest_path, state)
                            # Keep progress bar accurate for bytes not saved as partial progress.
                            excess = attempt_streamed - exc.written_bytes
                            if excess > 0:
                                tracker.sub_bytes(excess)
                        elif attempt_streamed > 0:
                            tracker.sub_bytes(attempt_streamed)

                        rotated_to = None
                        if attempt < retries and on_retry_rotate is not None:
                            rotated_to = on_retry_rotate(attempt_ip)

                        if attempt == retries:
                            raise DownloadError(str(exc)) from exc

                        tracker.clear_line()
                        rot_note = f"，已切换边缘 IP -> {rotated_to.strip('[]')}" if rotated_to else ""
                        resume_note = (
                            f"（保留块内进度 {resume_offset / 1024:.0f} KiB）"
                            if (eff_storage == "direct" and resume_offset > 0)
                            else ""
                        )
                        _safe_print(
                            f"{progress_prefix}分块 {index + 1}/{len(ranges)} 重试（{attempt + 1}/{retries}）{resume_note}{rot_note}: {exc}",
                            stream=sys.stderr,
                        )
                        wait_s = 1 if rotated_to else min(2 ** (attempt + 1), 8)
                        if stop.wait(wait_s):
                            return
                        continue

                    if eff_storage == "direct":
                        part_sha = sha256_file_range(data_path, start, count)
                    else:
                        if not pending.is_file() or pending.stat().st_size != count:
                            raise DownloadError(f"分块 {index} 落盘字节数不符（期望 {count}）")
                        part_sha = sha256_file(pending)
                        os.replace(pending, final)

                    with mutex:
                        new_completed_bytes += count
                        state["completed"][str(index)] = {"bytes": count, "sha256": part_sha}
                        if eff_storage == "direct" and isinstance(state.get("partial"), dict):
                            state["partial"].pop(str(index), None)
                        save_json_atomic(manifest_path, state)
                        done_parts = len(state["completed"])
                        done_bytes = sum(int(v.get("bytes", 0)) for v in state["completed"].values())
                        tracker.set_done_parts(done_parts, done_bytes)
                        if not tty_progress:
                            pct = (done_bytes / total_size) * 100.0 if total_size else 0.0
                            elapsed = max(time.monotonic() - transfer_started, 0.001)
                            rate_mibps = new_completed_bytes / 1_048_576 / elapsed
                            _safe_print(
                                f"{progress_prefix}完成分块 {done_parts}/{len(ranges)} ({pct:.1f}%, {done_bytes / 1_048_576:.1f}/{total_size / 1_048_576:.1f} MiB, {rate_mibps:.1f} MiB/s)",
                                stream=sys.stderr,
                            )
                    return
            finally:
                slot_sem.release()

        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [pool.submit(worker, i) for i in range(len(ranges))]
            try:
                for future in as_completed(futures):
                    future.result()
            except BaseException:
                stop.set()
                for future in futures:
                    future.cancel()
                tracker.clear_line()
                raise

        tracker.finish()
        transfer_finished = time.monotonic()
        if recheck_source is not None:
            after_identity = recheck_source()
            if after_identity is not None and after_identity != identity:
                raise DownloadError("下载前后源元数据发生变化，保留 checkpoint 并拒绝交付")
        recheck_finished = time.monotonic()

        full_hash = hashlib.sha256()
        if eff_storage == "direct":
            if data_path.is_symlink() or not data_path.is_file() or data_path.stat().st_size != total_size:
                raise DownloadError("data.downloading 大小与源总大小不符")
            with data_path.open("r+b") as data_stream:
                for i in range(len(ranges)):
                    start, end = ranges[i]
                    count = end - start + 1
                    data_stream.seek(start)
                    remaining = count
                    part_hash = hashlib.sha256()
                    while remaining > 0:
                        block = data_stream.read(min(1024 * 1024, remaining))
                        if not block:
                            raise DownloadError(f"分块 {i} 校验读取提前结束")
                        part_hash.update(block)
                        full_hash.update(block)
                        remaining -= len(block)
                    if part_hash.hexdigest() != state["completed"][str(i)]["sha256"]:
                        del state["completed"][str(i)]
                        if isinstance(state.get("partial"), dict):
                            state["partial"].pop(str(i), None)
                        save_json_atomic(manifest_path, state)
                        raise DownloadError(f"分块 {i} 摘要校验失败，已重置该块记录")
                data_stream.flush()
                os.fsync(data_stream.fileno())

            actual_sha = full_hash.hexdigest()
            if expected_sha256 and actual_sha.lower() != expected_sha256.lower():
                raise DownloadError(f"整文件 SHA-256 校验失败: 期望 {expected_sha256}，实际 {actual_sha}")

            try:
                os.link(data_path, dest)
            except OSError:
                if dest.exists():
                    raise DownloadError(f"目标已存在，拒绝覆盖: {dest}") from None
                os.replace(data_path, dest)
        else:
            fd, assembly_name = tempfile.mkstemp(prefix=f".{dest.name}.assembling-", dir=dest.parent)
            assembly = Path(assembly_name)
            try:
                with os.fdopen(fd, "wb") as out_stream:
                    for i in range(len(ranges)):
                        part_file = folder / f"{i:06d}.part"
                        if part_file.is_symlink():
                            raise DownloadError("分块文件不得为软链接")
                        part_hash = hashlib.sha256()
                        with part_file.open("rb") as src_stream:
                            for block in iter(lambda: src_stream.read(1024 * 1024), b""):
                                part_hash.update(block)
                                full_hash.update(block)
                                out_stream.write(block)
                        if part_hash.hexdigest() != state["completed"][str(i)]["sha256"]:
                            del state["completed"][str(i)]
                            save_json_atomic(manifest_path, state)
                            raise DownloadError(f"分块 {i} 摘要校验失败，已重置该块记录")
                    out_stream.flush()
                    os.fsync(out_stream.fileno())

                if assembly.stat().st_size != total_size:
                    raise DownloadError("合并文件字节数与源总大小不符")
                actual_sha = full_hash.hexdigest()
                if expected_sha256 and actual_sha.lower() != expected_sha256.lower():
                    raise DownloadError(f"整文件 SHA-256 校验失败: 期望 {expected_sha256}，实际 {actual_sha}")

                try:
                    os.link(assembly, dest)
                except OSError:
                    if dest.exists():
                        raise DownloadError(f"目标已存在，拒绝覆盖: {dest}") from None
                    os.replace(assembly, dest)
            finally:
                assembly.unlink(missing_ok=True)

        merge_finished = time.monotonic()
        if on_complete_cleanup is not None:
            on_complete_cleanup()
        if eff_storage == "direct":
            data_path.unlink(missing_ok=True)
        for i in range(len(ranges)):
            (folder / f"{i:06d}.part").unlink(missing_ok=True)
            (folder / f"{i:06d}.pending").unlink(missing_ok=True)
        manifest_path.unlink(missing_ok=True)

    # Remove lock file and checkpoint directory after releasing the lock handle (required on Windows).
    (folder / "lock").unlink(missing_ok=True)
    try:
        folder.rmdir()
    except OSError:
        pass

    finished = time.monotonic()
    transfer_seconds = transfer_finished - transfer_started
    mbps = (
        round(new_completed_bytes / 1_000_000 / transfer_seconds, 3)
        if new_completed_bytes and transfer_seconds > 0
        else None
    )
    mibps = (
        round(new_completed_bytes / 1_048_576 / transfer_seconds, 3)
        if new_completed_bytes and transfer_seconds > 0
        else None
    )
    return {
        "output": str(dest),
        "bytes": total_size,
        "size_MB": round(total_size / 1_000_000, 6),
        "sha256": actual_sha,
        "expected_sha256_verified": bool(expected_sha256),
        "seconds_this_run": round(finished - operation_started, 3),
        "concurrency": concurrency,
        "chunk_mib": chunk_mib,
        "chunk_mode": chunk_mode,
        "storage_mode": eff_storage,
        "new_completed_bytes": new_completed_bytes,
        "resumed_bytes": total_size - new_completed_bytes,
        "download_MBps": mbps,
        "download_MiBps": mibps,
        "timings": {
            "prepare_seconds": round(transfer_started - operation_started, 3),
            "download_seconds": round(transfer_seconds, 3),
            "source_recheck_seconds": round(recheck_finished - transfer_finished, 3),
            "merge_verify_seconds": round(merge_finished - recheck_finished, 3),
            "cleanup_seconds": round(finished - merge_finished, 3),
        },
    }


def fetch_http_range_part(
    http_client: HttpClient,
    url: str,
    *,
    start: int,
    end: int,
    count: int,
    total_size: int,
    target: Path,
    headers: dict[str, str] | None = None,
) -> None:
    """Fetch one HTTP 206 Range part into a dedicated temp file with Content-Range guard."""
    resp = http_client.request(
        url,
        target=target,
        headers=headers,
        byte_range=f"{start}-{end}",
        max_bytes=count,
    )
    if resp.rc == 0 and resp.status == 206:
        if resp.headers.get("content-range") != f"bytes {start}-{end}/{total_size}":
            raise DownloadError("响应 Content-Range 与请求分片不符")
        return
    if _retryable_failure(resp.rc, resp.status):
        raise _RetryablePartError(f"分块传输临时失败（HTTP {resp.status}，code {resp.rc}）")
    raise DownloadError(f"分块传输失败（HTTP {resp.status}，code {resp.rc}）；保留 checkpoint")


def fetch_http_range_to_offset(
    http_client: HttpClient,
    url: str,
    *,
    start: int,
    end: int,
    count: int,
    total_size: int,
    target: Path,
    target_offset: int,
    headers: dict[str, str] | None = None,
    on_bytes: Callable[[int], None] | None = None,
) -> None:
    """Stream one HTTP 206 Range slice directly into target at target_offset, preserving verified partial bytes on retryable drop."""
    expected_cr = f"bytes {start}-{end}/{total_size}"
    resp = http_client.request(
        url,
        target=target,
        target_offset=target_offset,
        headers=headers,
        byte_range=f"{start}-{end}",
        expected_status=206,
        expected_content_range=expected_cr,
        max_bytes=count,
        on_bytes=on_bytes,
    )
    if resp.rc == 0 and resp.status == 206:
        if resp.headers.get("content-range") != expected_cr:
            raise DownloadError("响应 Content-Range 与请求分片不符")
        if resp.bytes_written < count:
            raise _RetryablePartError(
                f"分块流提前结束（已写入 {resp.bytes_written}/{count} B）",
                written_bytes=resp.bytes_written,
            )
        return
    if _retryable_failure(resp.rc, resp.status):
        keep = (
            resp.bytes_written
            if (
                resp.status == 206
                and resp.headers.get("content-range") == expected_cr
                and 0 < resp.bytes_written < count
            )
            else 0
        )
        raise _RetryablePartError(
            f"分块传输临时失败（HTTP {resp.status}，code {resp.rc}）",
            written_bytes=keep,
        )
    raise DownloadError(f"分块传输失败（HTTP {resp.status}，code {resp.rc}）；保留 checkpoint")
