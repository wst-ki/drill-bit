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
) -> list[EdgeProbeResult]:
    """Probe base_url + probe_path across candidate IPs concurrently and rank reachable ones by latency."""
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
        ok = resp.rc == 0 and 200 <= resp.status < 500
        err = "" if ok else f"rc={resp.rc}, status={resp.status}"
        return EdgeProbeResult(ip=ip, ok=ok, status=resp.status, latency_ms=elapsed_ms if ok else None, error=err)

    results: list[EdgeProbeResult] = []
    with ThreadPoolExecutor(max_workers=max(1, min(workers, len(candidates)))) as pool:
        futures = [pool.submit(_probe_one, ip) for ip in candidates]
        for fut in as_completed(futures):
            results.append(fut.result())

    results.sort(key=lambda r: (not r.ok, r.latency_ms if r.latency_ms is not None else float("inf"), r.ip))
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
) -> tuple[str, list[EdgeProbeResult]]:
    """Return the lowest-latency reachable IP among candidates or raise DownloadError."""
    ips = load_edge_candidates(candidates=candidates, candidates_file=candidates_file)
    ranked = probe_edge_candidates(
        base_url,
        ips,
        probe_path=probe_path,
        timeout=timeout,
        ca_file=ca_file,
        allow_http=allow_http,
        engine=engine,
    )
    for item in ranked:
        if item.ok:
            return item.ip, ranked
    raise DownloadError("所有候选边缘 IP 均不可达；请检查网络或通过 --edge-candidates 提供可用 IP")
