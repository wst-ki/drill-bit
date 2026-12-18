"""Cloudflare public anycast edge IP probing and selection helper."""
from __future__ import annotations

import ipaddress
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from .client import DownloadError, HttpClient
from .source import validate_base_origin

# Public Cloudflare anycast IPv4 representatives from published CF ranges (https://www.cloudflare.com/ips-v4).
DEFAULT_CF_EDGE_CANDIDATES: tuple[str, ...] = (
    "141.101.115.1",
    "104.18.32.7",
    "104.16.132.229",
    "172.67.68.1",
    "162.159.135.234",
    "104.17.5.14",
    "108.162.192.1",
    "188.114.96.1",
)


@dataclass(frozen=True)
class EdgeProbeResult:
    ip: str
    ok: bool
    status: int
    latency_ms: float | None
    error: str = ""
    throughput_mibps: float | None = None
    speed_bytes: int | None = None
    speed_ms: float | None = None


def load_edge_candidates(
    *,
    candidates: Iterable[str] = (),
    candidates_file: Path | None = None,
) -> list[str]:
    """Validate and deduplicate candidate IPs, falling back to public CF anycast representatives."""
    raw_items: list[str] = list(candidates)
    if candidates_file is not None:
        expanded = candidates_file.expanduser()
        if not expanded.is_file():
            raise DownloadError(f"候选 IP 文件不存在: {expanded}")
        for line in expanded.read_text(encoding="utf-8").splitlines():
            item = line.strip()
            if item and not item.startswith("#"):
                raw_items.append(item)

    if not raw_items:
        raw_items = list(DEFAULT_CF_EDGE_CANDIDATES)

    deduped: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        try:
            addr = str(ipaddress.ip_address(item.strip()))
        except ValueError as exc:
            raise DownloadError(f"无效的候选 IP 地址: {item}") from exc
        if addr not in seen:
            seen.add(addr)
            deduped.append(addr)
    return deduped


def _build_speed_url(origin: str, speed_path: str, speed_bytes: int) -> str:
    sp = speed_path if speed_path.startswith("/") else f"/{speed_path}"
    if "bytes=" not in sp:
        sep = "&" if "?" in sp else "?"
        sp = f"{sp}{sep}bytes={speed_bytes}"
    return f"{origin}{sp}"


def probe_edge_candidates(
    base_url: str,
    candidates: list[str],
    *,
    probe_path: str = "/health",
    timeout: int = 5,
    ca_file: Path | None = None,
    allow_http: bool = False,
    engine: str = "auto",
    workers: int = 4,
    speed_path: str | None = None,
    speed_headers: dict[str, str] | None = None,
    speed_bytes: int = 1024 * 1024,
    speed_top_k: int = 3,
    speed_timeout: int = 6,
) -> list[EdgeProbeResult]:
    """Probe base_url + probe_path across candidate IPs and optionally run Stage-2 throughput tests."""
    origin = validate_base_origin(base_url, allow_http=allow_http, label="edge-base-url")
    path = probe_path if probe_path.startswith("/") else f"/{probe_path}"
    target_url = f"{origin}{path}"

    def _probe_one(ip: str) -> EdgeProbeResult:
        client = HttpClient(
            resolve_ip=ip,
            timeout=timeout,
            low_speed_limit=0,
            low_speed_time=0,
            ca_file=ca_file,
            allow_http=allow_http,
            engine=engine,
        )
        started = time.monotonic()
        try:
            resp = client.request(target_url, max_bytes=64 * 1024, probe_mode=True)
        except DownloadError as exc:
            return EdgeProbeResult(ip=ip, ok=False, status=0, latency_ms=None, error=str(exc))
        elapsed_ms = round((time.monotonic() - started) * 1000, 1)
        ok = resp.rc == 0 and 200 <= resp.status < 400
        err = "" if ok else f"rc={resp.rc}, status={resp.status}"
        return EdgeProbeResult(ip=ip, ok=ok, status=resp.status, latency_ms=elapsed_ms if ok else None, error=err)

    results: list[EdgeProbeResult] = []
    if candidates:
        with ThreadPoolExecutor(max_workers=max(1, min(workers, len(candidates)))) as pool:
            futures = [pool.submit(_probe_one, ip) for ip in candidates]
            for fut in as_completed(futures):
                results.append(fut.result())

    results.sort(key=lambda r: (not r.ok, r.latency_ms if r.latency_ms is not None else float("inf"), r.ip))

    if speed_path and speed_bytes > 0 and speed_top_k > 0:
        speed_url = _build_speed_url(origin, speed_path, speed_bytes)
        min_accept = max(1, speed_bytes // 2)
        tested = 0
        for idx, item in enumerate(results):
            if not item.ok or tested >= speed_top_k:
                continue
            tested += 1
            speed_client = HttpClient(
                resolve_ip=item.ip,
                timeout=max(1, speed_timeout),
                low_speed_limit=0,
                low_speed_time=0,
                ca_file=ca_file,
                allow_http=allow_http,
                engine=engine,
            )
            started = time.monotonic()
            try:
                resp = speed_client.request(
                    speed_url,
                    headers=speed_headers,
                    max_bytes=speed_bytes + 65536,
                    probe_mode=False,
                )
            except DownloadError:
                continue
            if resp.rc == 0 and resp.status in (404, 405, 501):
                # Older Worker without /probe: stop Stage 2 and gracefully fall back to RTT ranking.
                break
            if resp.rc == 0 and resp.status in (200, 206):
                received = len(resp.data) if resp.data is not None else 0
                if received >= min_accept:
                    elapsed = max(time.monotonic() - started, 0.001)
                    mibps = round((received / 1_048_576) / elapsed, 3)
                    speed_ms = round(elapsed * 1000, 1)
                    results[idx] = EdgeProbeResult(
                        ip=item.ip,
                        ok=item.ok,
                        status=item.status,
                        latency_ms=item.latency_ms,
                        error=item.error,
                        throughput_mibps=mibps,
                        speed_bytes=received,
                        speed_ms=speed_ms,
                    )

    results.sort(
        key=lambda r: (
            not r.ok,
            r.throughput_mibps is None,
            -(r.throughput_mibps if r.throughput_mibps is not None else 0.0),
            r.latency_ms if r.latency_ms is not None else float("inf"),
            r.ip,
        )
    )
    return results


def select_best_edge_ip(
    base_url: str,
    *,
    candidates: Iterable[str] = (),
    candidates_file: Path | None = None,
    probe_path: str = "/health",
    timeout: int = 5,
    ca_file: Path | None = None,
    allow_http: bool = False,
    engine: str = "auto",
    speed_path: str | None = None,
    speed_headers: dict[str, str] | None = None,
    speed_bytes: int = 1024 * 1024,
    speed_top_k: int = 3,
    speed_timeout: int = 6,
) -> tuple[str, list[EdgeProbeResult]]:
    """Return the best reachable IP among candidates (by throughput when available, else RTT)."""
    ips = load_edge_candidates(candidates=candidates, candidates_file=candidates_file)
    ranked = probe_edge_candidates(
        base_url,
        ips,
        probe_path=probe_path,
        timeout=timeout,
        ca_file=ca_file,
        allow_http=allow_http,
        engine=engine,
        speed_path=speed_path,
        speed_headers=speed_headers,
        speed_bytes=speed_bytes,
        speed_top_k=speed_top_k,
        speed_timeout=speed_timeout,
    )
    for item in ranked:
        if item.ok:
            return item.ip, ranked
    raise DownloadError("所有候选边缘 IP 均不可达；请检查网络或通过 --edge-candidates-file 提供可用 IP")
