"""Environment, route, and Cloudflare Worker diagnostics (`drill doctor`)."""
from __future__ import annotations

import json
import os
import platform
import shutil
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from . import __version__
from .client import DownloadError, HttpClient, detect_curl_version, probe_http_range
from .edge import EdgeProbeResult, load_edge_candidates, probe_edge_candidates
from .source import validate_base_origin

DEFAULT_DOCTOR_TARGET = (
    "https://sentinel-cogs.s3.us-west-2.amazonaws.com/"
    "sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif"
)


def _probe_single_origin(
    url: str,
    *,
    path: str,
    timeout: int,
    ca_file: Path | None,
    allow_http: bool,
    engine: str,
    resolve_ip: str | None = None,
    headers: dict[str, str] | None = None,
    probe_mode: bool = True,
    max_bytes: int = 64 * 1024,
) -> tuple[dict[str, Any], bytes | None]:
    origin = validate_base_origin(url, allow_http=allow_http, label="doctor-url")
    rel = path if path.startswith("/") else f"/{path}"
    target_url = f"{origin}{rel}"
    client = HttpClient(
        resolve_ip=resolve_ip,
        timeout=max(1, timeout),
        low_speed_limit=0,
        low_speed_time=0,
        ca_file=ca_file,
        allow_http=allow_http,
        engine=engine,
    )
    started = time.monotonic()
    try:
        resp = client.request(
            target_url,
            headers=headers,
            max_bytes=max_bytes,
            probe_mode=probe_mode,
        )
    except DownloadError as exc:
        return (
            {"ok": False, "status": 0, "latency_ms": None, "error": str(exc)},
            None,
        )
    elapsed_ms = round((time.monotonic() - started) * 1000, 1)
    ok = resp.rc == 0 and 200 <= resp.status < 400
    err = "" if ok else f"rc={resp.rc}, status={resp.status}"
    return (
        {
            "ok": ok,
            "status": resp.status,
            "latency_ms": elapsed_ms if ok else None,
            "error": err,
        },
        resp.data,
    )


def _fetch_health_metadata(
    origin: str,
    *,
    timeout: int,
    ca_file: Path | None,
    allow_http: bool,
    engine: str,
    resolve_ip: str | None = None,
) -> tuple[dict[str, Any], bool | None, str | None]:
    status_info, data = _probe_single_origin(
        origin,
        path="/health",
        timeout=timeout,
        ca_file=ca_file,
        allow_http=allow_http,
        engine=engine,
        resolve_ip=resolve_ip,
        probe_mode=False,
        max_bytes=64 * 1024,
    )
    r2_enabled: bool | None = None
    probe_endpoint: str | None = None
    if status_info["ok"] and data:
        try:
            parsed = json.loads(data)
            if isinstance(parsed, dict):
                if isinstance(parsed.get("r2_enabled"), bool):
                    r2_enabled = parsed["r2_enabled"]
                if isinstance(parsed.get("probe_endpoint"), str):
                    probe_endpoint = parsed["probe_endpoint"]
        except ValueError:
            pass
    return status_info, r2_enabled, probe_endpoint


def _check_worker_auth(
    origin: str,
    *,
    cf_token: str,
    resolve_ip: str | None,
    timeout: int,
    ca_file: Path | None,
    allow_http: bool,
    engine: str,
) -> tuple[bool, str, str]:
    """Verify Worker Bearer token via /probe (preferred) or /proxy 400-vs-401 fallback."""
    client = HttpClient(
        resolve_ip=resolve_ip,
        timeout=max(1, timeout),
        low_speed_limit=0,
        low_speed_time=0,
        ca_file=ca_file,
        allow_http=allow_http,
        engine=engine,
    )
    headers = {"Authorization": f"Bearer {cf_token}"}
    try:
        resp = client.request(
            f"{origin}/probe?bytes=65536",
            headers=headers,
            max_bytes=128 * 1024,
            probe_mode=False,
        )
    except DownloadError as exc:
        return False, "", str(exc)

    if resp.rc == 0 and resp.status == 200:
        return True, "/probe", ""
    if resp.rc == 0 and resp.status == 401:
        return False, "/probe", "HTTP 401 unauthorized (TRANSIT_TOKEN 不匹配)"
    if resp.rc == 0 and resp.status in (404, 405, 501):
        # Older Worker without /probe: GET /proxy without ?url returns 400 after auth succeeds, 401 if invalid.
        try:
            proxy_resp = client.request(
                f"{origin}/proxy",
                headers=headers,
                max_bytes=64 * 1024,
                probe_mode=False,
            )
        except DownloadError as exc:
            return False, "/proxy", str(exc)
        if proxy_resp.rc == 0 and proxy_resp.status in (200, 400):
            return True, "/proxy", ""
        if proxy_resp.rc == 0 and proxy_resp.status == 401:
            return False, "/proxy", "HTTP 401 unauthorized (TRANSIT_TOKEN 不匹配)"
        return False, "/proxy", f"rc={proxy_resp.rc}, status={proxy_resp.status}"
    return False, "/probe", f"rc={resp.rc}, status={resp.status}"


def _edge_result_dict(item: EdgeProbeResult) -> dict[str, Any]:
    out: dict[str, Any] = {
        "ip": item.ip,
        "ok": item.ok,
        "status": item.status,
        "latency_ms": item.latency_ms,
        "error": item.error,
    }
    if item.throughput_mibps is not None:
        out["throughput_mibps"] = item.throughput_mibps
    if item.speed_bytes is not None:
        out["speed_bytes"] = item.speed_bytes
    if item.speed_ms is not None:
        out["speed_ms"] = item.speed_ms
    return out


def _suggest_filename(target: str) -> str:
    path = urlsplit(target).path.rstrip("/")
    name = path.rsplit("/", 1)[-1] if path else ""
    return name or "download.bin"


def run_doctor(
    *,
    worker_url: str | None = None,
    cf_token: str | None = None,
    cf_token_env: str = "DRILL_CF_TOKEN",
    openlist_url: str | None = None,
    target: str = DEFAULT_DOCTOR_TARGET,
    skip_direct: bool = False,
    candidates: list[str] | None = None,
    candidates_file: Path | None = None,
    speed_bytes: int = 1024 * 1024,
    speed_top_k: int = 3,
    timeout: int = 6,
    ca_file: Path | None = None,
    allow_http: bool = False,
    engine: str = "auto",
) -> tuple[dict[str, Any], int]:
    """Run environment, direct, Worker, and OpenList diagnostics; return (report, exit_code)."""
    curl_ver = detect_curl_version()
    ProbeClient = HttpClient(
        timeout=max(1, timeout),
        low_speed_limit=0,
        low_speed_time=0,
        ca_file=ca_file,
        allow_http=allow_http,
        engine=engine,
    )
    env_info: dict[str, Any] = {
        "engine": f"python-{ProbeClient.backend}",
        "version": __version__,
        "os": platform.system().lower(),
        "arch": platform.machine(),
        "curl_version": ".".join(str(x) for x in curl_ver) if curl_ver else None,
        "has_rclone": bool(shutil.which("rclone")),
        "has_wrangler": bool(shutil.which("wrangler")),
    }

    # 1. Direct check
    if skip_direct:
        direct_info: dict[str, Any] = {"skipped": True, "ok": None}
    else:
        started = time.monotonic()
        try:
            size, ranged = probe_http_range(ProbeClient, target)
            direct_info = {
                "skipped": False,
                "target": target,
                "ok": True,
                "latency_ms": round((time.monotonic() - started) * 1000, 1),
                "size": size,
                "ranged": ranged,
                "error": "",
            }
        except DownloadError as exc:
            direct_info = {
                "skipped": False,
                "target": target,
                "ok": False,
                "latency_ms": None,
                "size": None,
                "ranged": None,
                "error": str(exc),
            }

    candidate_ips = load_edge_candidates(
        candidates=candidates or (),
        candidates_file=candidates_file,
    )

    # 2. Worker check
    if worker_url:
        origin = validate_base_origin(worker_url, allow_http=allow_http, label="worker-url")
        default_dns, r2_enabled, probe_endpoint = _fetch_health_metadata(
            origin,
            timeout=timeout,
            ca_file=ca_file,
            allow_http=allow_http,
            engine=engine,
        )
        speed_headers = {"Authorization": f"Bearer {cf_token}"} if cf_token else None
        ranked = probe_edge_candidates(
            origin,
            candidate_ips,
            probe_path="/health",
            timeout=timeout,
            ca_file=ca_file,
            allow_http=allow_http,
            engine=engine,
            speed_path="/probe" if (cf_token and speed_bytes > 0) else None,
            speed_headers=speed_headers,
            speed_bytes=speed_bytes,
            speed_top_k=speed_top_k,
            speed_timeout=max(timeout, 6),
        )
        best = next((r for r in ranked if r.ok), None)
        recommended_ip = best.ip if best else None
        selection_mode = (
            "throughput" if (best and best.throughput_mibps is not None) else "latency"
        )
        if recommended_ip and (r2_enabled is None or probe_endpoint is None):
            _, r2_edge, pe_edge = _fetch_health_metadata(
                origin,
                timeout=timeout,
                ca_file=ca_file,
                allow_http=allow_http,
                engine=engine,
                resolve_ip=recommended_ip,
            )
            if r2_enabled is None:
                r2_enabled = r2_edge
            if probe_endpoint is None:
                probe_endpoint = pe_edge

        auth_ok: bool | None = None
        auth_method = ""
        auth_error = ""
        if cf_token and (default_dns["ok"] or recommended_ip):
            auth_ok, auth_method, auth_error = _check_worker_auth(
                origin,
                cf_token=cf_token,
                resolve_ip=recommended_ip or None,
                timeout=timeout,
                ca_file=ca_file,
                allow_http=allow_http,
                engine=engine,
            )

        worker_info: dict[str, Any] = {
            "configured": True,
            "url": origin,
            "default_dns": default_dns,
            "recommended_ip": recommended_ip,
            "selection_mode": selection_mode if recommended_ip else None,
            "r2_enabled": r2_enabled,
            "probe_endpoint": probe_endpoint,
            "token_provided": bool(cf_token),
            "auth_ok": auth_ok,
            "auth_method": auth_method or None,
            "auth_error": auth_error,
            "edge_results": [_edge_result_dict(r) for r in ranked],
        }
    else:
        worker_info = {"configured": False}

    # 3. OpenList check
    if openlist_url:
        ol_origin = validate_base_origin(openlist_url, allow_http=allow_http, label="openlist-base-url")
        ol_default, _ = _probe_single_origin(
            ol_origin,
            path="/",
            timeout=timeout,
            ca_file=ca_file,
            allow_http=allow_http,
            engine=engine,
        )
        ol_ranked = probe_edge_candidates(
            ol_origin,
            candidate_ips,
            probe_path="/",
            timeout=timeout,
            ca_file=ca_file,
            allow_http=allow_http,
            engine=engine,
            speed_path=None,
            speed_bytes=0,
        )
        ol_best = next((r.ip for r in ol_ranked if r.ok), None)
        openlist_info: dict[str, Any] = {
            "configured": True,
            "url": ol_origin,
            "default_dns": ol_default,
            "recommended_ip": ol_best,
            "reachable": bool(ol_default["ok"] or ol_best),
        }
    else:
        openlist_info = {"configured": False}

    # 4. Recommendation & exit status
    filename = _suggest_filename(target)
    worker_reachable = bool(
        worker_info.get("configured")
        and (worker_info["default_dns"]["ok"] or worker_info.get("recommended_ip"))
    )
    openlist_reachable = bool(openlist_info.get("configured") and openlist_info.get("reachable"))
    direct_ok = bool(direct_info.get("ok") is True)
    auth_failed = worker_info.get("auth_ok") is False

    notes: list[str] = []
    if worker_reachable and worker_info.get("auth_ok") is True:
        w_url = worker_info["url"]
        rec_ip = worker_info.get("recommended_ip")
        ip_flag = "--edge-race" if rec_ip else ""
        cmd = (
            f"drill pull --relay cf-proxy --worker-url {w_url} "
            f"--cf-token-env {cf_token_env} {ip_flag} "
            f"--target '{target}' --output ./downloads/{filename}"
        ).replace("  ", " ")
        if rec_ip:
            notes.append(f"当前优选 CF 入口 IP: {rec_ip}（也可显式传 --resolve-ip {rec_ip}）")
        if worker_info.get("r2_enabled"):
            notes.append("Worker 已绑定 R2，如需分块缓冲可将 --relay 改为 cf-r2（默认 cf-proxy 零 R2 更快）")
        if worker_info.get("probe_endpoint") is None:
            notes.append("Worker 暂未检测到 /probe 端点，当前已自动回退 RTT 优选；升级 relays/cf-worker 可开启 1 MiB 微测速")
        recommendation = {
            "relay": "cf-proxy",
            "summary": "Cloudflare Worker 通道可达且令牌鉴权通过，推荐默认免 R2 的 cf-proxy 路线",
            "command": cmd,
            "notes": notes,
        }
        exit_code = 0
    elif worker_reachable and auth_failed:
        notes.append(f"Worker 鉴权失败：{worker_info.get('auth_error')}")
        notes.append(f"请核对 {cf_token_env} / --cf-token-file 是否与 npx wrangler secret put TRANSIT_TOKEN 一致")
        recommendation = {
            "relay": "cf-proxy",
            "summary": "Worker 网络可达但 TRANSIT_TOKEN 鉴权失败（HTTP 401），请修正令牌后重试",
            "command": f"drill pull --relay cf-proxy --worker-url {worker_info['url']} --cf-token-file ~/.config/drill-bit/transit.token --edge-race --target '{target}' --output ./downloads/{filename}",
            "notes": notes,
        }
        exit_code = 1
    elif worker_reachable and not worker_info.get("token_provided"):
        notes.append(f"未提供 CF Worker 令牌（可通过环境变量 {cf_token_env} 或 --cf-token-file 传入）")
        if openlist_reachable:
            notes.append("同时检测到 OpenList 可达，也可走 openlist 路线")
        elif direct_ok:
            notes.append("同时检测到源站直连可达，可临时先用 --relay direct")
        recommendation = {
            "relay": "cf-proxy",
            "summary": f"Worker 网络可达，补全 {cf_token_env} 或 --cf-token-file 后即可启用 cf-proxy",
            "command": f"drill pull --relay cf-proxy --worker-url {worker_info['url']} --cf-token-env {cf_token_env} --edge-race --target '{target}' --output ./downloads/{filename}",
            "notes": notes,
        }
        exit_code = 0 if (openlist_reachable or direct_ok) else 1
    elif openlist_reachable:
        ol_url = openlist_info["url"]
        rec_ip = openlist_info.get("recommended_ip")
        ip_flag = f"--resolve-ip {rec_ip} " if (rec_ip and not openlist_info["default_dns"]["ok"]) else "--edge-race "
        if rec_ip:
            notes.append(f"OpenList 推荐入口 IP: {rec_ip}")
        recommendation = {
            "relay": "openlist",
            "summary": "OpenList 实例可达，推荐通过 drill list + drill pull --relay openlist 分块回拉",
            "command": f"drill list --base-url {ol_url} --password-file ~/.config/drill-bit/openlist.pass {ip_flag}--path '/'",
            "notes": notes,
        }
        exit_code = 0
    elif direct_ok:
        notes.append("当前网络可直接访问源站并已开启断点续传与低速熔断；若后续跨洋断流可接入免费 cf-proxy")
        recommendation = {
            "relay": "direct",
            "summary": "源站直连探测正常，可直接用 --relay direct 起步",
            "command": f"drill pull --relay direct --target '{target}' --output ./downloads/{filename}",
            "notes": notes,
        }
        exit_code = 0
    else:
        notes.append("零绑卡方案：参考 relays/cf-worker/README.md 用 1 个免费 CF 账号 + 可托管域名 5 分钟部署 cf-proxy")
        notes.append("已有 Google Colab + 网盘方案：运行 drill stage 生成 Colab 异步转存任务包")
        recommendation = {
            "relay": "colab-rclone",
            "summary": "未检测到可用直连或中转通道，建议按需部署免 R2 的 cf-proxy 或改用 Colab + rclone 两阶段路线",
            "command": f"drill stage --target '{target}' --rclone-remote onedrive:remote-sensing-staging --out-dir ./stage-bundle",
            "notes": notes,
        }
        exit_code = 1

    report = {
        "environment": env_info,
        "direct": direct_info,
        "worker": worker_info,
        "openlist": openlist_info,
        "recommendation": recommendation,
    }
    return report, exit_code


def format_doctor_report(report: dict[str, Any]) -> str:
    """Render a human-readable diagnostic summary without leaking secrets."""
    env = report["environment"]
    direct = report["direct"]
    worker = report["worker"]
    openlist = report["openlist"]
    rec = report["recommendation"]

    lines = [
        "=== drill-bit 环境与路由体检 (drill doctor) ===",
        f"[环境] engine={env['engine']} version={env['version']} os={env['os']}/{env['arch']} "
        f"rclone={'yes' if env['has_rclone'] else 'no'} wrangler={'yes' if env['has_wrangler'] else 'no'}",
    ]
    if direct.get("skipped"):
        lines.append("[直连] 已跳过 (--skip-direct)")
    elif direct.get("ok"):
        lines.append(
            f"[直连] 可达 ({direct.get('latency_ms')} ms, size={direct.get('size')}, ranged={direct.get('ranged')})"
        )
    else:
        lines.append(f"[直连] 不可达/受限: {direct.get('error')}")

    if not worker.get("configured"):
        lines.append("[Worker] 未配置（可传 --worker-url 或设置 DRILL_CF_WORKER_URL）")
    else:
        dns_ok = worker["default_dns"]["ok"]
        rec_ip = worker.get("recommended_ip")
        auth_state = (
            "未提供令牌"
            if not worker.get("token_provided")
            else ("鉴权通过" if worker.get("auth_ok") else f"鉴权失败: {worker.get('auth_error')}")
        )
        lines.append(
            f"[Worker] {worker['url']} | 默认DNS={'通' if dns_ok else '不通'} | "
            f"优选IP={rec_ip or '无'} ({worker.get('selection_mode') or '-'}) | "
            f"R2={worker.get('r2_enabled')} | 令牌={auth_state}"
        )

    if not openlist.get("configured"):
        lines.append("[OpenList] 未配置")
    else:
        lines.append(
            f"[OpenList] {openlist['url']} | 默认DNS={'通' if openlist['default_dns']['ok'] else '不通'} | "
            f"优选IP={openlist.get('recommended_ip') or '无'}"
        )

    lines.append("")
    lines.append(f"[推荐路线] {rec['relay']} — {rec['summary']}")
    lines.append(f"[参考命令] {rec['command']}")
    for note in rec.get("notes") or []:
        lines.append(f"  - {note}")
    return "\n".join(lines)
