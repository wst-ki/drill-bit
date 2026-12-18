"""Client engine: curl 8.4+ (preferred) with stdlib urllib fallback, locking, checkpoints, and SHA-256."""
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
from urllib.parse import urlsplit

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


class HttpClient:
    """Bounded HTTP(S) client using curl >= 8.4.0 when present, with stdlib fallback."""

    def __init__(
        self,
        *,
        resolve_ip: str | None = None,
        timeout: int = 300,
        low_speed_limit: int = 1024,
        low_speed_time: int = 30,
        ca_file: Path | None = None,
        allow_http: bool = False,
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
        self.resolve_ip: str | None = None
        if resolve_ip:
            addr = ipaddress.ip_address(resolve_ip)
            self.resolve_ip = f"[{addr}]" if addr.version == 6 else str(addr)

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

    def request(
        self,
        url: str,
        *,
        method: str = "GET",
        json_payload: object | None = None,
        target: Path | None = None,
        headers: dict[str, str] | None = None,
        byte_range: str | None = None,
        max_bytes: int = 4 * 1024 * 1024,
        probe_mode: bool = False,
    ) -> HttpResponse:
        if max_bytes <= 0:
            raise DownloadError("响应大小上限必须大于零")
        if self.backend == "curl":
            return self._request_curl(
                url,
                method=method,
                json_payload=json_payload,
                target=target,
                headers=headers,
                byte_range=byte_range,
                max_bytes=max_bytes,
                probe_mode=probe_mode,
            )
        return self._request_stdlib(
            url,
            method=method,
            json_payload=json_payload,
            target=target,
            headers=headers,
            byte_range=byte_range,
            max_bytes=max_bytes,
            probe_mode=probe_mode,
        )

    def _request_curl(
        self,
        url: str,
        *,
        method: str,
        json_payload: object | None,
        target: Path | None,
        headers: dict[str, str] | None,
        byte_range: str | None,
        max_bytes: int,
        probe_mode: bool = False,
    ) -> HttpResponse:
        parsed = urlsplit(url)
        config = [
            "url = " + _quoted(url),
            "connect-timeout = 10",
            f"max-time = {self.timeout}",
            f"max-filesize = {max_bytes}",
            "silent",
            "show-error",
        ]
        if not probe_mode and self.low_speed_limit > 0 and self.low_speed_time > 0:
            config += [
                f"speed-limit = {self.low_speed_limit}",
                f"speed-time = {self.low_speed_time}",
            ]
        if self.resolve_ip and parsed.hostname:
            port = parsed.port or (80 if parsed.scheme == "http" else 443)
            config.append("resolve = " + _quoted(f"{parsed.hostname}:{port}:{self.resolve_ip}"))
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

        env = {
            k: v
            for k, v in os.environ.items()
            if k.lower() not in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}
        }
        proto = "http,https" if self.allow_http else "=https"
        with tempfile.TemporaryDirectory(prefix="drill-http-") as scratch:
            body = Path(target) if target else Path(scratch) / "body"
            header_file = Path(scratch) / "headers"
            config += [
                "output = " + _quoted(body),
                "dump-header = " + _quoted(header_file),
                'write-out = "%{http_code}"',
            ]
            try:
                proc = subprocess.run(
                    ["curl", "-q", "--noproxy", "*", "--proto", proto, "--config", "-"],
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
            data = body.read_bytes() if (target is None and body.exists() and not probe_mode) else None
            return HttpResponse(rc=rc, status=status, headers=parsed_headers, data=data)

    def _request_stdlib(
        self,
        url: str,
        *,
        method: str,
        json_payload: object | None,
        target: Path | None,
        headers: dict[str, str] | None,
        byte_range: str | None,
        max_bytes: int,
        probe_mode: bool = False,
    ) -> HttpResponse:
        parsed = urlsplit(url)
        if parsed.scheme not in (("http", "https") if self.allow_http else ("https",)):
            raise DownloadError("不支持的 URL 协议")
        req_headers = dict(headers or {})
        body_bytes: bytes | None = None
        if json_payload is not None:
            if method == "GET":
                method = "POST"
            req_headers["Content-Type"] = "application/json"
            body_bytes = json.dumps(json_payload).encode("utf-8")
        if byte_range is not None:
            req_headers["Range"] = f"bytes={byte_range}"

        host = parsed.hostname or ""
        port = parsed.port or (80 if parsed.scheme == "http" else 443)
        connect_host = self.resolve_ip.strip("[]") if self.resolve_ip else host
        path_with_query = parsed.path or "/"
        if parsed.query:
            path_with_query += "?" + parsed.query

        ssl_ctx = None
        if parsed.scheme == "https":
            ssl_ctx = ssl.create_default_context(
                cafile=str(self.ca_file) if self.ca_file else None
            )

        sock_timeout = (
            min(self.timeout, max(1, self.low_speed_time))
            if (not probe_mode and self.low_speed_limit > 0 and self.low_speed_time > 0)
            else self.timeout
        )
        deadline = time.monotonic() + self.timeout
        conn: http.client.HTTPConnection | None = None
        try:
            if parsed.scheme == "https":
                conn = _SNIHTTPSConnection(
                    connect_host,
                    port=port,
                    timeout=sock_timeout,
                    context=ssl_ctx,
                    sni_hostname=host,
                )
                req_headers.setdefault("Host", parsed.netloc)
            else:
                conn = http.client.HTTPConnection(connect_host, port=port, timeout=sock_timeout)
                req_headers.setdefault("Host", parsed.netloc)

            conn.request(method, path_with_query, body=body_bytes, headers=req_headers)
            resp = conn.getresponse()
            resp_headers = {k.lower(): v.strip() for k, v in resp.getheaders()}
            if probe_mode and resp.status == 200:
                return HttpResponse(rc=0, status=200, headers=resp_headers, data=None)
            cl_raw = resp_headers.get("content-length")
            if cl_raw and cl_raw.isdigit() and int(cl_raw) > max_bytes:
                raise DownloadError(f"响应长度 {cl_raw} 超过上限 {max_bytes}")

            total = 0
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
                with Path(target).open("wb") as handle:
                    while True:
                        buf = _read_bounded()
                        if not buf:
                            break
                        handle.write(buf)
                return HttpResponse(rc=0, status=resp.status, headers=resp_headers, data=None)

            while True:
                buf = _read_bounded()
                if not buf:
                    break
                chunks.append(buf)
            return HttpResponse(rc=0, status=resp.status, headers=resp_headers, data=b"".join(chunks))
        except DownloadError:
            raise
        except (OSError, TimeoutError, socket.error, http.client.HTTPException, ssl.SSLError):
            return HttpResponse(rc=28, status=0, headers={}, data=None)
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


def _parse_header_dump(header_file: Path) -> dict[str, str]:
    parsed: dict[str, str] = {}
    if not header_file.exists():
        return parsed
    for line in header_file.read_text(errors="replace").splitlines():
        if line.startswith("HTTP/"):
            parsed = {}
        elif ":" in line:
            key, value = line.split(":", 1)
            parsed[key.lower()] = value.strip()
    return parsed


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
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


def _safe_print(msg: str, *, stream: object | None = None) -> None:
    """Print status/progress without crashing on non-UTF-8 consoles such as Windows cp1252."""
    out = sys.stdout if stream is None else stream
    try:
        print(msg, file=out, flush=True)  # type: ignore[arg-type]
    except UnicodeEncodeError:
        enc = getattr(out, "encoding", None) or "utf-8"
        safe_msg = msg.encode(enc, errors="replace").decode(enc, errors="replace")
        print(safe_msg, file=out, flush=True)  # type: ignore[arg-type]


def _retryable_failure(rc: int, status: int) -> bool:
    return status == 429 or status >= 500 or rc in RETRYABLE_CURL_CODES


PartFetcher = Callable[[int, int, int, int, Path], None]
RecheckFn = Callable[[], dict | None]
CleanupFn = Callable[[], None]


def run_chunked_download(
    *,
    output: Path,
    total_size: int,
    identity: dict,
    fetch_part: PartFetcher,
    chunk_mib: int = 128,
    chunk_mode: str = "fixed",
    concurrency: int = 4,
    retries: int = 2,
    recheck_source: RecheckFn | None = None,
    expected_sha256: str | None = None,
    on_complete_cleanup: CleanupFn | None = None,
) -> dict:
    """Concurrent chunked download with checkpoint resume, SHA-256 verification, and exclusive output."""
    if total_size <= 0:
        raise DownloadError("目标文件大小必须大于 0")
    if not 1 <= chunk_mib <= 2048 or not 1 <= concurrency <= 16 or not 0 <= retries <= 5:
        raise DownloadError("分块、并发或重试参数超出安全范围")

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
        else:
            existing = {p.name for p in folder.iterdir()}
            if existing != {"lock"}:
                raise DownloadError("checkpoint 目录包含未知文件，拒绝接管")
            state = dict(expected_meta, completed={})
            save_json_atomic(manifest_path, state)

        mutex = threading.Lock()
        stop = threading.Event()
        transfer_started = time.monotonic()
        new_completed_bytes = 0

        def worker(index: int) -> None:
            nonlocal new_completed_bytes
            start, end = ranges[index]
            count = end - start + 1
            final = folder / f"{index:06d}.part"
            pending = folder / f"{index:06d}.pending"
            if final.is_symlink() or pending.is_symlink():
                raise DownloadError("分块文件不得为软链接")

            rec = state["completed"].get(str(index))
            if rec and final.is_file() and final.stat().st_size == count:
                return

            for attempt in range(retries + 1):
                if stop.is_set():
                    return
                try:
                    pending.unlink(missing_ok=True)
                    fetch_part(index, start, end, count, pending)
                except _RetryablePartError as exc:
                    if attempt == retries or stop.wait(min(2 ** (attempt + 1), 8)):
                        raise DownloadError(str(exc)) from exc
                    _safe_print(
                        f"分块 {index + 1}/{len(ranges)} 重试（{attempt + 1}/{retries}）: {exc}"
                    )
                    continue

                if not pending.is_file() or pending.stat().st_size != count:
                    raise DownloadError(f"分块 {index} 落盘字节数不符（期望 {count}）")
                part_sha = sha256_file(pending)
                os.replace(pending, final)
                with mutex:
                    new_completed_bytes += count
                    state["completed"][str(index)] = {"bytes": count, "sha256": part_sha}
                    save_json_atomic(manifest_path, state)
                    done_parts = len(state["completed"])
                    done_bytes = sum(int(v.get("bytes", 0)) for v in state["completed"].values())
                    pct = (done_bytes / total_size) * 100.0 if total_size else 0.0
                    elapsed = max(time.monotonic() - transfer_started, 0.001)
                    rate_mibps = new_completed_bytes / 1_048_576 / elapsed
                    _safe_print(
                        f"完成分块 {done_parts}/{len(ranges)} ({pct:.1f}%, {done_bytes / 1_048_576:.1f}/{total_size / 1_048_576:.1f} MiB, {rate_mibps:.1f} MiB/s)"
                    )
                return

        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [pool.submit(worker, i) for i in range(len(ranges))]
            try:
                for future in as_completed(futures):
                    future.result()
            except BaseException:
                stop.set()
                for future in futures:
                    future.cancel()
                raise

        transfer_finished = time.monotonic()
        if recheck_source is not None:
            after_identity = recheck_source()
            if after_identity is not None and after_identity != identity:
                raise DownloadError("下载前后源元数据发生变化，保留 checkpoint 并拒绝交付")
        recheck_finished = time.monotonic()

        full_hash = hashlib.sha256()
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
                # Some filesystems do not support hard links; fall back to exclusive O_CREAT|O_EXCL copy/rename.
                if dest.exists():
                    raise DownloadError(f"目标已存在，拒绝覆盖: {dest}") from None
                os.replace(assembly, dest)
        finally:
            assembly.unlink(missing_ok=True)

        merge_finished = time.monotonic()
        if on_complete_cleanup is not None:
            on_complete_cleanup()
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


class _RetryablePartError(Exception):
    """Internal retryable signal inside run_chunked_download."""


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
    """Fetch one HTTP 206 Range part with Content-Range and exact byte-length guard."""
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
