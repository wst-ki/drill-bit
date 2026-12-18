"""Unified CLI entrypoint for drill-bit (`probe`, `stage`, `pull`, `inspect`, `list`, `verify`, `init-config`, `edge-check`, `doctor`)."""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from . import __version__
from .client import DownloadError, HttpClient, sha256_file
from .config import (
    DEFAULT_CONCURRENCY,
    DEFAULT_LOW_SPEED_LIMIT,
    DEFAULT_LOW_SPEED_TIME,
    DEFAULT_MAX_R2_INFLIGHT_GIB,
    DEFAULT_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    ConfigError,
    load_json_config,
    parse_chunk_mib,
    read_secret,
)
from .doctor import DEFAULT_DOCTOR_TARGET, format_doctor_report, run_doctor
from .edge import load_edge_candidates, probe_edge_candidates, select_best_edge_ip
from .relays import (
    CfProxyRelay,
    CfR2Relay,
    ColabRcloneRelay,
    DirectRelay,
    OpenListRelay,
    RelayAdapter,
    generate_colab_stage_bundle,
)
from .source import SourceError, SourceTarget, build_upstream_headers, load_targets

RELAY_CHOICES = ("cf-r2", "cf-proxy", "openlist", "colab-rclone", "direct")


def _add_common_http_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, default=None, help="可选 JSON 配置文件路径")
    parser.add_argument("--relay", choices=RELAY_CHOICES, default=None, help="指定中转模块")
    parser.add_argument("--resolve-ip", default=None, help="临时固定 CF/服务端入口 IP（保持 TLS/SNI 校验）")
    parser.add_argument("--edge-race", action="store_true", help="自动测速候选 CF 边缘 IP 并选用最快入口")
    parser.add_argument("--edge-candidates-file", type=Path, default=None, help="自定义候选边缘 IP 文件")
    parser.add_argument("--edge-speed-bytes", type=int, default=1024 * 1024, help="edge-race 微测速下载字节数（默认 1048576，0 仅测 RTT）")
    parser.add_argument("--edge-speed-top", type=int, default=3, help="edge-race 对 RTT 前 K 个节点做微测速（默认 3）")
    parser.add_argument("--ca-file", type=Path, default=None, help="可选可信 CA 证书文件路径")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--low-speed-limit", type=int, default=None, help="低速熔断阈值（字节/秒，默认 1024，0 关闭）")
    parser.add_argument("--low-speed-time", type=int, default=None, help="低速持续触发秒数（默认 30，0 关闭）")
    parser.add_argument("--engine", choices=("auto", "curl", "stdlib"), default="auto")
    parser.add_argument("--allow-http", action="store_true", help="仅限本地测试：允许明文 HTTP")

    # CF Worker options
    parser.add_argument("--worker-url", default=None, help="Cloudflare Worker 自定义域名（如 https://your-worker.example.com）")
    parser.add_argument("--cf-token-file", type=Path, default=None)
    parser.add_argument("--cf-token-stdin", action="store_true")
    parser.add_argument("--cf-token-env", default="DRILL_CF_TOKEN")
    parser.add_argument("--max-inflight-gib", type=float, default=None, help="cf-r2 峰值 R2 驻留上限（默认 5.0 GiB）")

    # OpenList options
    parser.add_argument("--base-url", default=None, help="OpenList 实例域名")
    parser.add_argument("--username", default=None)
    parser.add_argument("--password-file", type=Path, default=None)
    parser.add_argument("--token-file", type=Path, default=None)
    parser.add_argument("--password-stdin", action="store_true")
    parser.add_argument("--token-stdin", action="store_true")
    parser.add_argument("--path-password-file", type=Path, default=None)

    # Colab / rclone options
    parser.add_argument("--rclone-remote", default=None, help="rclone 目标/源路径，如 onedrive:staging")


def _add_source_args(parser: argparse.ArgumentParser) -> None:
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--target", default=None, help="单个目标（HTTPS URL、OpenList 路径或 rclone 路径如 onedrive:dir/a.tif）")
    src.add_argument("--list", dest="list_file", type=Path, default=None, help="批量 URL 文本或 JSON 清单文件")
    parser.add_argument("--upstream-bearer-file", type=Path, default=None, help="上游源站 Bearer Token 文件")
    parser.add_argument("--upstream-bearer-env", default=None, help="读取上游 Bearer Token 的环境变量名")
    parser.add_argument("--upstream-cookie-file", type=Path, default=None, help="上游源站 Cookie 文件")
    parser.add_argument("--upstream-header", action="append", default=[], help="额外上游请求头（可多次指定）")


def _resolve_cf_token(
    args: argparse.Namespace,
    cfg: dict[str, Any],
    relay_name: str,
    *,
    required: bool,
) -> str | None:
    relays_cfg = cfg.get("relays") if isinstance(cfg.get("relays"), dict) else {}
    rcfg = relays_cfg.get(relay_name, {}) if isinstance(relays_cfg.get(relay_name), dict) else {}
    token_env = rcfg.get("token_env") or getattr(args, "cf_token_env", "DRILL_CF_TOKEN")
    return read_secret(
        file_path=getattr(args, "cf_token_file", None),
        use_stdin=getattr(args, "cf_token_stdin", False),
        env_name=token_env,
        required=required,
        label="CF Worker TRANSIT_TOKEN",
    )


def _build_relay(
    args: argparse.Namespace,
    cfg: dict[str, Any],
    http_client: HttpClient,
    *,
    cf_token: str | None = None,
) -> RelayAdapter:
    relays_cfg = cfg.get("relays") if isinstance(cfg.get("relays"), dict) else {}
    relay_name = args.relay or cfg.get("default_relay") or "cf-proxy"
    rcfg = relays_cfg.get(relay_name, {}) if isinstance(relays_cfg.get(relay_name), dict) else {}

    if relay_name == "direct":
        return DirectRelay(http_client)

    if relay_name in ("cf-r2", "cf-proxy"):
        worker_url = args.worker_url or os.environ.get("DRILL_CF_WORKER_URL") or rcfg.get("worker_url")
        if not worker_url:
            raise ConfigError(f"{relay_name} 需要 --worker-url 或环境变量 DRILL_CF_WORKER_URL")
        token = cf_token if cf_token is not None else _resolve_cf_token(args, cfg, relay_name, required=True)
        assert token is not None
        if relay_name == "cf-proxy":
            return CfProxyRelay(http_client, worker_url=worker_url, token=token, allow_http=args.allow_http)
        max_gib = (
            args.max_inflight_gib
            if args.max_inflight_gib is not None
            else float(cfg.get("max_r2_inflight_gib", DEFAULT_MAX_R2_INFLIGHT_GIB))
        )
        return CfR2Relay(
            http_client,
            worker_url=worker_url,
            token=token,
            max_inflight_gib=max_gib,
            allow_http=args.allow_http,
        )

    if relay_name == "openlist":
        base_url = args.base_url or os.environ.get("DRILL_OPENLIST_URL") or rcfg.get("base_url")
        if not base_url:
            raise ConfigError("openlist 需要 --base-url 或环境变量 DRILL_OPENLIST_URL")
        username = args.username or os.environ.get("DRILL_OPENLIST_USER") or rcfg.get("username") or "admin"
        pass_file = args.password_file or (
            Path(os.environ["DRILL_OPENLIST_PASS_FILE"])
            if os.environ.get("DRILL_OPENLIST_PASS_FILE")
            else (Path(rcfg["password_file"]) if rcfg.get("password_file") else None)
        )
        token = read_secret(
            file_path=args.token_file,
            use_stdin=args.token_stdin,
            required=False,
            label="OpenList Token",
        )
        password = None
        if not token:
            password = read_secret(
                file_path=pass_file,
                use_stdin=args.password_stdin,
                required=True,
                label="OpenList 密码",
            )
        path_password = (
            read_secret(
                file_path=args.path_password_file,
                required=False,
                label="OpenList 目录密码",
            )
            or ""
        )
        return OpenListRelay(
            http_client,
            base_url=base_url,
            username=username,
            password=password,
            token=token,
            path_password=path_password,
            allow_http=args.allow_http,
        )

    if relay_name == "colab-rclone":
        remote = args.rclone_remote or rcfg.get("rclone_remote")
        return ColabRcloneRelay(rclone_remote=remote)

    raise ConfigError(f"不支持的中转模块: {relay_name}")


def _make_http_client(
    args: argparse.Namespace,
    cfg: dict[str, Any],
    *,
    cf_token: str | None = None,
) -> HttpClient:
    relays_cfg = cfg.get("relays") if isinstance(cfg.get("relays"), dict) else {}
    relay_name = args.relay or cfg.get("default_relay") or "cf-proxy"
    rcfg = relays_cfg.get(relay_name, {}) if isinstance(relays_cfg.get(relay_name), dict) else {}
    resolve_ip = args.resolve_ip or rcfg.get("resolve_ip")
    if not resolve_ip and getattr(args, "edge_race", False):
        if relay_name in ("cf-proxy", "cf-r2"):
            race_url = args.worker_url or os.environ.get("DRILL_CF_WORKER_URL") or rcfg.get("worker_url")
            probe_path = "/health"
        elif relay_name == "openlist":
            race_url = args.base_url or os.environ.get("DRILL_OPENLIST_URL") or rcfg.get("base_url")
            probe_path = "/"
        else:
            race_url = None
            probe_path = "/health"
        if race_url:
            speed_bytes = getattr(args, "edge_speed_bytes", 1024 * 1024)
            speed_top = getattr(args, "edge_speed_top", 3)
            use_speed = (
                relay_name in ("cf-proxy", "cf-r2")
                and cf_token is not None
                and speed_bytes > 0
                and speed_top > 0
            )
            best_ip, ranked = select_best_edge_ip(
                race_url,
                candidates_file=getattr(args, "edge_candidates_file", None),
                probe_path=probe_path,
                timeout=min(args.timeout, 6),
                ca_file=args.ca_file,
                allow_http=args.allow_http,
                engine=args.engine,
                speed_path="/probe" if use_speed else None,
                speed_headers={"Authorization": f"Bearer {cf_token}"} if use_speed else None,
                speed_bytes=speed_bytes if use_speed else 0,
                speed_top_k=speed_top if use_speed else 0,
                speed_timeout=6,
            )
            resolve_ip = best_ip
            winner = next((r for r in ranked if r.ip == best_ip), None)
            if winner and winner.throughput_mibps is not None:
                print(
                    f"edge-race 选中入口 IP: {resolve_ip} (微测速 {winner.throughput_mibps:.2f} MiB/s, RTT {winner.latency_ms} ms)",
                    flush=True,
                )
            elif winner and winner.latency_ms is not None:
                print(f"edge-race 选中入口 IP: {resolve_ip} (RTT {winner.latency_ms} ms)", flush=True)
            else:
                print(f"edge-race 选中入口 IP: {resolve_ip}", flush=True)

    low_speed_limit = (
        args.low_speed_limit
        if args.low_speed_limit is not None
        else int(cfg.get("low_speed_limit", DEFAULT_LOW_SPEED_LIMIT))
    )
    low_speed_time = (
        args.low_speed_time
        if args.low_speed_time is not None
        else int(cfg.get("low_speed_time", DEFAULT_LOW_SPEED_TIME))
    )
    return HttpClient(
        resolve_ip=resolve_ip,
        timeout=args.timeout,
        low_speed_limit=low_speed_limit,
        low_speed_time=low_speed_time,
        ca_file=args.ca_file,
        allow_http=args.allow_http,
        engine=args.engine,
    )


def _cmd_probe(args: argparse.Namespace) -> int:
    cfg = load_json_config(args.config)
    relay_name = args.relay or cfg.get("default_relay") or "cf-proxy"
    cf_token = (
        _resolve_cf_token(args, cfg, relay_name, required=True)
        if relay_name in ("cf-proxy", "cf-r2")
        else None
    )
    http_client = _make_http_client(args, cfg, cf_token=cf_token)
    relay = _build_relay(args, cfg, http_client, cf_token=cf_token)
    headers = build_upstream_headers(
        bearer_file=args.upstream_bearer_file,
        bearer_env=args.upstream_bearer_env,
        cookie_file=args.upstream_cookie_file,
        extra_headers=args.upstream_header,
    )
    targets = load_targets(
        target=args.target,
        list_file=args.list_file,
        allow_http=args.allow_http,
        headers=headers,
    )
    results = []
    for item in targets:
        info = relay.probe(item)
        results.append(
            {
                "relay": info.relay,
                "target": info.target,
                "size": info.size,
                "ranged": info.ranged,
                "note": info.note,
            }
        )
    print(json.dumps(results[0] if len(results) == 1 else {"items": results}, ensure_ascii=False, indent=2))
    return 0


def _cmd_stage(args: argparse.Namespace) -> int:
    cfg = load_json_config(args.config)
    relays_cfg = cfg.get("relays") if isinstance(cfg.get("relays"), dict) else {}
    rcfg = relays_cfg.get("colab-rclone", {}) if isinstance(relays_cfg.get("colab-rclone"), dict) else {}
    remote = args.rclone_remote or rcfg.get("rclone_remote")
    if not remote:
        raise ConfigError("stage 需要 --rclone-remote（例如 onedrive:remote-sensing-staging）")
    openlist_prefix = args.openlist_prefix or rcfg.get("openlist_prefix")
    targets = load_targets(
        target=args.target,
        list_file=args.list_file,
        allow_http=args.allow_http,
    )
    summary = generate_colab_stage_bundle(
        targets,
        out_dir=args.out_dir,
        rclone_remote=remote,
        openlist_prefix=openlist_prefix,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def _cmd_pull(args: argparse.Namespace) -> int:
    cfg = load_json_config(args.config)
    relay_name = args.relay or cfg.get("default_relay") or "cf-proxy"
    cf_token = (
        _resolve_cf_token(args, cfg, relay_name, required=True)
        if relay_name in ("cf-proxy", "cf-r2")
        else None
    )
    http_client = _make_http_client(args, cfg, cf_token=cf_token)
    relay = _build_relay(args, cfg, http_client, cf_token=cf_token)
    chunk_mib = parse_chunk_mib(args.chunk_mib) if args.chunk_mib is not None else parse_chunk_mib(cfg.get("chunk_mib"))
    concurrency = (
        args.concurrency if args.concurrency is not None else int(cfg.get("concurrency", DEFAULT_CONCURRENCY))
    )
    retries = args.retries if args.retries is not None else int(cfg.get("retries", DEFAULT_RETRIES))

    headers = build_upstream_headers(
        bearer_file=args.upstream_bearer_file,
        bearer_env=args.upstream_bearer_env,
        cookie_file=args.upstream_cookie_file,
        extra_headers=args.upstream_header,
    )
    targets = load_targets(
        target=args.target,
        list_file=args.list_file,
        allow_http=args.allow_http,
        headers=headers,
    )

    if len(targets) == 1 and args.output is not None:
        report = relay.pull(
            targets[0],
            args.output,
            chunk_mib=chunk_mib,
            concurrency=concurrency,
            retries=retries,
        )
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0

    if args.out_dir is None:
        if len(targets) == 1:
            raise ConfigError("单文件下载请提供 --output 或 --out-dir")
        raise ConfigError("批量清单下载请提供 --out-dir")

    out_dir = args.out_dir.expanduser().resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    reports = []
    failures = []
    for idx, item in enumerate(targets, 1):
        name = item.output_name or f"item_{idx:04d}.bin"
        dest = out_dir / name
        try:
            report = relay.pull(
                item,
                dest,
                chunk_mib=chunk_mib,
                concurrency=concurrency,
                retries=retries,
            )
            reports.append(report)
        except (DownloadError, SourceError, ConfigError) as exc:
            if not args.continue_on_error:
                raise
            failures.append({"target": item.source, "output": str(dest), "error": str(exc)})

    summary = {"completed": reports, "failed": failures}
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 1 if failures else 0


def _cmd_openlist_query(args: argparse.Namespace, *, mode: str) -> int:
    cfg = load_json_config(args.config)
    args.relay = "openlist"
    http_client = _make_http_client(args, cfg)
    relay = _build_relay(args, cfg, http_client)
    assert isinstance(relay, OpenListRelay)
    if mode == "inspect":
        data = relay.inspect(args.path)
    else:
        data = relay.list_directory(args.path, page=args.page, per_page=args.per_page)
    print(json.dumps(data, ensure_ascii=False, indent=2))
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    file_path = args.file.expanduser().resolve()
    if not file_path.is_file():
        raise DownloadError(f"待校验文件不存在: {file_path}")
    actual_size = file_path.stat().st_size
    actual_sha = sha256_file(file_path)
    ok = True
    if args.expected_size is not None and actual_size != args.expected_size:
        ok = False
    if args.expected_sha256 and actual_sha.lower() != args.expected_sha256.lower():
        ok = False
    print(
        json.dumps(
            {
                "file": str(file_path),
                "size": actual_size,
                "sha256": actual_sha,
                "ok": ok,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if ok else 1


def _cmd_init_config(args: argparse.Namespace) -> int:
    dest = args.output.expanduser()
    if dest.exists() and not args.force:
        raise ConfigError(f"配置文件已存在，拒绝覆盖: {dest}（可用 --force 覆盖）")
    template = Path(__file__).resolve().parents[1] / "config.example.json"
    if not template.is_file():
        raise ConfigError("未找到 config.example.json 模板")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(template.read_text(encoding="utf-8"), encoding="utf-8")
    print(f"已生成配置文件模板: {dest}")
    return 0


def _cmd_edge_check(args: argparse.Namespace) -> int:
    cfg = load_json_config(args.config)
    relays_cfg = cfg.get("relays") if isinstance(cfg.get("relays"), dict) else {}
    rcfg = relays_cfg.get("cf-proxy", {}) if isinstance(relays_cfg.get("cf-proxy"), dict) else {}
    base_url = args.base_url or os.environ.get("DRILL_CF_WORKER_URL") or rcfg.get("worker_url")
    if not base_url:
        raise ConfigError("edge-check 需要 --base-url 或环境变量 DRILL_CF_WORKER_URL")
    cf_token = _resolve_cf_token(args, cfg, "cf-proxy", required=False)
    candidates = load_edge_candidates(
        candidates=args.candidate,
        candidates_file=args.candidates_file,
    )
    use_speed = cf_token is not None and args.speed_bytes > 0 and args.speed_top > 0
    ranked = probe_edge_candidates(
        base_url,
        candidates,
        probe_path=args.probe_path,
        timeout=args.timeout,
        ca_file=args.ca_file,
        allow_http=args.allow_http,
        engine=args.engine,
        speed_path=args.speed_path if use_speed else None,
        speed_headers={"Authorization": f"Bearer {cf_token}"} if use_speed else None,
        speed_bytes=args.speed_bytes if use_speed else 0,
        speed_top_k=args.speed_top if use_speed else 0,
        speed_timeout=max(args.timeout, 6),
    )
    best_item = next((r for r in ranked if r.ok), None)
    best = best_item.ip if best_item else None
    selection_mode = "throughput" if (best_item and best_item.throughput_mibps is not None) else "latency"
    serialized_results = []
    for r in ranked:
        entry: dict[str, Any] = {
            "ip": r.ip,
            "ok": r.ok,
            "status": r.status,
            "latency_ms": r.latency_ms,
            "error": r.error,
        }
        if r.throughput_mibps is not None:
            entry["throughput_mibps"] = r.throughput_mibps
        if r.speed_bytes is not None:
            entry["speed_bytes"] = r.speed_bytes
        if r.speed_ms is not None:
            entry["speed_ms"] = r.speed_ms
        serialized_results.append(entry)
    print(
        json.dumps(
            {
                "base_url": base_url,
                "probe_path": args.probe_path,
                "selection_mode": selection_mode,
                "recommended_ip": best,
                "results": serialized_results,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if best else 1


def _cmd_doctor(args: argparse.Namespace) -> int:
    cfg = load_json_config(args.config)
    relays_cfg = cfg.get("relays") if isinstance(cfg.get("relays"), dict) else {}
    cf_proxy_cfg = relays_cfg.get("cf-proxy", {}) if isinstance(relays_cfg.get("cf-proxy"), dict) else {}
    cf_r2_cfg = relays_cfg.get("cf-r2", {}) if isinstance(relays_cfg.get("cf-r2"), dict) else {}
    ol_cfg = relays_cfg.get("openlist", {}) if isinstance(relays_cfg.get("openlist"), dict) else {}

    worker_url = (
        args.worker_url
        or os.environ.get("DRILL_CF_WORKER_URL")
        or cf_proxy_cfg.get("worker_url")
        or cf_r2_cfg.get("worker_url")
    )
    openlist_url = (
        args.base_url
        or os.environ.get("DRILL_OPENLIST_URL")
        or ol_cfg.get("base_url")
    )
    token_env = cf_proxy_cfg.get("token_env") or cf_r2_cfg.get("token_env") or args.cf_token_env
    cf_token = read_secret(
        file_path=args.cf_token_file,
        use_stdin=args.cf_token_stdin,
        env_name=token_env,
        required=False,
        label="CF Worker TRANSIT_TOKEN",
    )
    report, exit_code = run_doctor(
        worker_url=worker_url,
        cf_token=cf_token,
        cf_token_env=token_env,
        openlist_url=openlist_url,
        target=args.target,
        skip_direct=args.skip_direct,
        candidates=args.candidate,
        candidates_file=args.candidates_file,
        speed_bytes=args.speed_bytes,
        speed_top_k=args.speed_top,
        timeout=args.timeout,
        ca_file=args.ca_file,
        allow_http=args.allow_http,
        engine=args.engine,
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(format_doctor_report(report))
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="drill",
        description="drill-bit: 模块化大规模科研与遥感数据跨网中转下载工具",
    )
    parser.add_argument("--version", action="version", version=f"drill {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p_probe = sub.add_parser("probe", help="探测数据源大小、HTTP Range 支持与中转状态")
    _add_common_http_args(p_probe)
    _add_source_args(p_probe)

    p_stage = sub.add_parser("stage", help="生成 Colab + rclone 异步转存任务包")
    p_stage.add_argument("--config", type=Path, default=None)
    p_stage.add_argument("--rclone-remote", default=None, help="目标 rclone 远端，如 onedrive:staging")
    p_stage.add_argument("--openlist-prefix", default=None, help="对应的 OpenList 挂载目录前缀")
    p_stage.add_argument("--out-dir", type=Path, default=Path("./drill-stage-bundle"))
    p_stage.add_argument("--allow-http", action="store_true")
    src_stage = p_stage.add_mutually_exclusive_group(required=True)
    src_stage.add_argument("--target", default=None)
    src_stage.add_argument("--list", dest="list_file", type=Path, default=None)

    p_pull = sub.add_parser("pull", help="通过选定中转模块断点并发下载到本地")
    _add_common_http_args(p_pull)
    _add_source_args(p_pull)
    p_pull.add_argument("--output", type=Path, default=None, help="单文件本地保存路径")
    p_pull.add_argument("--out-dir", type=Path, default=None, help="批量或单文件保存目录")
    p_pull.add_argument("--chunk-mib", default=None, help="分块大小 MiB（默认 auto 按文件大小自适应，或 1..2048 整数）")
    p_pull.add_argument("--concurrency", type=int, default=None)
    p_pull.add_argument("--retries", type=int, default=None)
    p_pull.add_argument("--continue-on-error", action="store_true")

    p_inspect = sub.add_parser("inspect", help="查询 OpenList 文件/目录元数据（不下载）")
    _add_common_http_args(p_inspect)
    p_inspect.add_argument("--path", required=True)

    p_list = sub.add_parser("list", help="分页列出 OpenList 目录内容（不递归）")
    _add_common_http_args(p_list)
    p_list.add_argument("--path", required=True)
    p_list.add_argument("--page", type=int, default=1)
    p_list.add_argument("--per-page", type=int, default=50)

    p_verify = sub.add_parser("verify", help="校验本地文件大小与 SHA-256")
    p_verify.add_argument("--file", type=Path, required=True)
    p_verify.add_argument("--expected-size", type=int, default=None)
    p_verify.add_argument("--expected-sha256", default=None)

    p_init = sub.add_parser("init-config", help="初始化本地脱敏配置文件模板")
    p_init.add_argument("--output", type=Path, default=Path("~/.config/drill-bit/config.json"))
    p_init.add_argument("--force", action="store_true")

    p_edge = sub.add_parser("edge-check", help="测速候选 Cloudflare 边缘 IP 并推荐最优 --resolve-ip")
    p_edge.add_argument("--config", type=Path, default=None)
    p_edge.add_argument("--base-url", default=None, help="目标 Worker 或 OpenList 域名")
    p_edge.add_argument("--probe-path", default="/health", help="探测路径（默认 /health）")
    p_edge.add_argument("--candidate", action="append", default=[], help="追加候选 IP（可多次指定）")
    p_edge.add_argument("--candidates-file", type=Path, default=None, help="候选 IP 列表文件")
    p_edge.add_argument("--cf-token-file", type=Path, default=None)
    p_edge.add_argument("--cf-token-stdin", action="store_true")
    p_edge.add_argument("--cf-token-env", default="DRILL_CF_TOKEN")
    p_edge.add_argument("--speed-path", default="/probe", help="二阶段微测速端点路径（默认 /probe）")
    p_edge.add_argument("--speed-bytes", type=int, default=1024 * 1024, help="二阶段微测速字节数（默认 1048576，0 仅测 RTT）")
    p_edge.add_argument("--speed-top", type=int, default=3, help="对 RTT 前 K 个节点做微测速（默认 3）")
    p_edge.add_argument("--timeout", type=int, default=5)
    p_edge.add_argument("--ca-file", type=Path, default=None)
    p_edge.add_argument("--engine", choices=("auto", "curl", "stdlib"), default="auto")
    p_edge.add_argument("--allow-http", action="store_true")

    p_doc = sub.add_parser("doctor", help="一键体检本地环境、直连可达性、Worker 鉴权与推荐路线")
    p_doc.add_argument("--config", type=Path, default=None)
    p_doc.add_argument("--worker-url", default=None, help="Cloudflare Worker 自定义域名")
    p_doc.add_argument("--cf-token-file", type=Path, default=None)
    p_doc.add_argument("--cf-token-stdin", action="store_true")
    p_doc.add_argument("--cf-token-env", default="DRILL_CF_TOKEN")
    p_doc.add_argument("--base-url", default=None, help="OpenList 实例域名")
    p_doc.add_argument("--target", default=DEFAULT_DOCTOR_TARGET, help="用于直连探测的公开样例 URL")
    p_doc.add_argument("--skip-direct", action="store_true", help="跳过外网直连探测")
    p_doc.add_argument("--candidate", action="append", default=[], help="追加候选边缘 IP（可多次指定）")
    p_doc.add_argument("--candidates-file", type=Path, default=None, help="候选边缘 IP 列表文件")
    p_doc.add_argument("--speed-bytes", type=int, default=1024 * 1024, help="边缘微测速字节数（默认 1048576，0 仅测 RTT）")
    p_doc.add_argument("--speed-top", type=int, default=3, help="对 RTT 前 K 个节点做微测速（默认 3）")
    p_doc.add_argument("--timeout", type=int, default=6)
    p_doc.add_argument("--ca-file", type=Path, default=None)
    p_doc.add_argument("--engine", choices=("auto", "curl", "stdlib"), default="auto")
    p_doc.add_argument("--allow-http", action="store_true")
    p_doc.add_argument("--json", action="store_true", help="输出结构化 JSON 诊断报告")

    return parser


def main(argv: list[str] | None = None) -> int:
    for _stream in (sys.stdout, sys.stderr):
        reconfig = getattr(_stream, "reconfigure", None)
        if callable(reconfig):
            try:
                reconfig(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "probe":
            return _cmd_probe(args)
        if args.command == "stage":
            return _cmd_stage(args)
        if args.command == "pull":
            return _cmd_pull(args)
        if args.command == "inspect":
            return _cmd_openlist_query(args, mode="inspect")
        if args.command == "list":
            return _cmd_openlist_query(args, mode="list")
        if args.command == "verify":
            return _cmd_verify(args)
        if args.command == "init-config":
            return _cmd_init_config(args)
        if args.command == "edge-check":
            return _cmd_edge_check(args)
        if args.command == "doctor":
            return _cmd_doctor(args)
        parser.error("unknown command")
        return 2
    except KeyboardInterrupt:
        print("已中断；已完成分块保留在 .drill-parts，可重跑续传", file=sys.stderr)
        return 130
    except (DownloadError, SourceError, ConfigError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"本地文件系统异常: {exc.strerror or exc}", file=sys.stderr)
        return 1
