"""Unified CLI entrypoint for drill-bit (`setup`, `probe`, `stage`, `pull`, `inspect`, `list`, `verify`, `init-config`, `edge-check`, `doctor`)."""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import __version__
from .client import BatchSlots, DownloadError, HttpClient, _safe_print, bounded_map, publish_file, sha256_file
from .config import (
    DEFAULT_CONCURRENCY,
    DEFAULT_LOW_SPEED_LIMIT,
    DEFAULT_LOW_SPEED_TIME,
    DEFAULT_MAX_R2_INFLIGHT_GIB,
    DEFAULT_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    ConfigError,
    default_config_path,
    load_effective_config,
    parse_chunk_mib,
    read_secret,
)
from .doctor import DEFAULT_DOCTOR_TARGET, format_doctor_report, run_doctor
from .edge import load_edge_candidates, select_best_edge_ip, probe_edge_candidates
from .relays import (
    CfProxyRelay,
    CfR2Relay,
    ColabRcloneRelay,
    DirectRelay,
    OpenListRelay,
    RelayAdapter,
    generate_colab_stage_bundle,
)
from .resources import template_text
from .manifest import write_private_text
from .setup_wizard import config_output_path, run_setup
from .source import SourceError, SourceTarget, build_upstream_headers, load_target_batch, output_name_key, validate_sha256
from .verify import verify_manifest

RELAY_CHOICES = ("cf-r2", "cf-proxy", "openlist", "colab-rclone", "direct")
STORAGE_CHOICES = ("auto", "direct", "parts")


def _add_common_http_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, default=None, help="可选 JSON 配置文件路径")
    parser.add_argument("--relay", choices=RELAY_CHOICES, default=None, help="指定中转模块")
    parser.add_argument("--resolve-ip", default=None, help="临时固定 CF/服务端入口 IP（保持 TLS/SNI 校验）")
    parser.add_argument("--edge-race", action="store_true", help="自动测速候选 CF 边缘 IP 并选用最快入口（保留 Top-K 故障切换池）")
    parser.add_argument("--no-edge-race", action="store_true", help="显式禁用配置文件中默认的 edge_race")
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
    parser.add_argument("target_pos", nargs="?", default=None, help="单个目标简写（等同 --target）")
    parser.add_argument("--target", default=None, help="单个目标（HTTPS URL、OpenList 路径或 rclone 路径如 onedrive:dir/a.tif）")
    parser.add_argument("--list", dest="list_file", type=Path, default=None, help="批量 URL 文本或 JSON 清单文件")
    parser.add_argument("--upstream-bearer-file", type=Path, default=None, help="上游源站 Bearer Token 文件")
    parser.add_argument("--upstream-bearer-env", default=None, help="读取上游 Bearer Token 的环境变量名")
    parser.add_argument("--upstream-cookie-file", type=Path, default=None, help="上游源站 Cookie 文件")
    parser.add_argument("--upstream-header", action="append", default=[], help="额外上游请求头（可多次指定）")


def _resolve_target_arg(args: argparse.Namespace) -> str | None:
    if args.target_pos and (args.target or args.list_file):
        raise SourceError("位置参数 <target> 不能与 --target 或 --list 同时使用")
    if args.target and args.list_file:
        raise SourceError("请二选一提供 --target 或 --list")
    return args.target or args.target_pos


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
    cli_file = getattr(args, "cf_token_file", None)
    use_stdin = getattr(args, "cf_token_stdin", False)

    # Precedence: CLI (--cf-token-file / --cf-token-stdin) > ENV > config.json token_file
    if cli_file is not None or use_stdin:
        return read_secret(
            file_path=cli_file,
            use_stdin=use_stdin,
            env_name=token_env,
            required=required,
            label="CF Worker TRANSIT_TOKEN",
        )
    env_tok = read_secret(
        file_path=None,
        use_stdin=False,
        env_name=token_env,
        required=False,
        label="CF Worker TRANSIT_TOKEN",
    )
    if env_tok is not None:
        return env_tok
    cfg_tok_file = rcfg.get("token_file")
    if cfg_tok_file:
        return read_secret(
            file_path=Path(str(cfg_tok_file)),
            use_stdin=False,
            env_name=None,
            required=required,
            label="CF Worker TRANSIT_TOKEN",
        )
    if required:
        raise ConfigError(f"缺少CF Worker TRANSIT_TOKEN：请通过文件、stdin 或环境变量 {token_env} 提供")
    return None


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
    edge_ips: list[str] = []

    want_edge_race = (
        not resolve_ip
        and not getattr(args, "no_edge_race", False)
        and (getattr(args, "edge_race", False) or bool(cfg.get("edge_race", False)))
    )
    if want_edge_race:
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
            pool_limit = max(1, int(speed_top or 3))
            edge_ips = [r.ip for r in ranked if r.ok][:pool_limit]
            resolve_ip = best_ip
            winner = next((r for r in ranked if r.ip == best_ip), None)
            backup_note = f"，备用 {edge_ips[1:]}" if len(edge_ips) > 1 else ""
            if winner and winner.throughput_mibps is not None:
                _safe_print(
                    f"edge-race 选中入口 IP: {resolve_ip} (微测速 {winner.throughput_mibps:.2f} MiB/s, RTT {winner.latency_ms} ms){backup_note}",
                    stream=sys.stderr,
                )
            elif winner and winner.latency_ms is not None:
                _safe_print(
                    f"edge-race 选中入口 IP: {resolve_ip} (RTT {winner.latency_ms} ms){backup_note}",
                    stream=sys.stderr,
                )
            else:
                _safe_print(f"edge-race 选中入口 IP: {resolve_ip}{backup_note}", stream=sys.stderr)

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
        edge_ips=edge_ips or None,
        timeout=args.timeout,
        low_speed_limit=low_speed_limit,
        low_speed_time=low_speed_time,
        ca_file=args.ca_file,
        allow_http=args.allow_http,
        follow_redirects=(relay_name != "openlist"),
        engine=args.engine,
    )


def _check_skip_existing(dest: Path, target: SourceTarget, relay: RelayAdapter) -> dict[str, Any] | None:
    """Return skip report if dest already exists and passes validation; None if download should proceed."""
    if not dest.exists() and not dest.is_symlink():
        return None
    if dest.is_symlink():
        raise DownloadError(f"目标路径为软链接，拒绝跳过或覆盖: {dest}")
    if not dest.is_file():
        raise DownloadError(f"目标路径非普通文件: {dest}")
    actual_size = dest.stat().st_size
    if target.expected_size is not None:
        if actual_size != target.expected_size:
            raise DownloadError(
                f"已存在文件大小不符，拒绝跳过: {dest}（期望 {target.expected_size}，实际 {actual_size}）"
            )
        verified = "size"
    elif not target.expected_sha256:
        remote_size = relay.probe(target).size
        if remote_size is None or actual_size != remote_size:
            raise DownloadError(
                f"无法确认已有文件与源大小一致，拒绝跳过: {dest}（源 {remote_size}，实际 {actual_size}）"
            )
        verified = "remote-size"

    actual_sha: str | None = None
    if target.expected_sha256:
        actual_sha = sha256_file(dest)
        if actual_sha.lower() != target.expected_sha256.lower():
            raise DownloadError(
                f"已存在文件 SHA-256 校验失败，拒绝跳过: {dest}（期望 {target.expected_sha256}，实际 {actual_sha}）"
            )
        verified = "sha256"

    return {
        "output": str(dest),
        "target": target.source,
        "bytes": actual_size,
        "sha256": actual_sha,
        "skipped": True,
        "verified": verified,
    }


def _failure_to_manifest_item(target: SourceTarget, error: str) -> dict[str, Any]:
    entry: dict[str, Any] = {}
    if target.kind == "http":
        entry["url"] = target.source
    else:
        entry["staged_path"] = target.source
    if target.output_name:
        entry["output_name"] = target.output_name
    if target.expected_size is not None:
        entry["size"] = target.expected_size
    if target.expected_sha256:
        entry["sha256"] = target.expected_sha256
    entry["error"] = error
    return entry


def _failure_path(out_dir: Path, requested: Path | None, planned: set[Path]) -> Path:
    if requested is not None:
        path = requested.expanduser().absolute()
        if path.exists() or path.is_symlink() or path.parent.resolve() / output_name_key(path.name) in planned:
            raise ConfigError("--failed-manifest 与现有文件或下载目标冲突，请使用新路径")
        return path
    path = out_dir / "failed_manifest.json"
    serial = 0
    while path in planned or path.exists() or path.is_symlink():
        serial += 1
        path = out_dir / f"failed_manifest.{serial}.json"
    return path


def _write_failures(path: Path, items: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".drill-failures-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump({
                "version": 1,
                "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "items": items,
            }, stream, ensure_ascii=False, indent=2)
        publish_file(Path(name), path)
    finally:
        Path(name).unlink(missing_ok=True)


def _cmd_probe(args: argparse.Namespace) -> int:
    cfg = load_effective_config(args.config)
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
    targets, incomplete = load_target_batch(
        target=_resolve_target_arg(args),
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
    report = results[0] if len(results) == 1 else {"items": results}
    if incomplete:
        report["incomplete_count"] = incomplete
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 1 if incomplete else 0


def _cmd_stage(args: argparse.Namespace) -> int:
    cfg = load_effective_config(args.config)
    relays_cfg = cfg.get("relays") if isinstance(cfg.get("relays"), dict) else {}
    rcfg = relays_cfg.get("colab-rclone", {}) if isinstance(relays_cfg.get("colab-rclone"), dict) else {}
    remote = args.rclone_remote or rcfg.get("rclone_remote")
    if not remote:
        raise ConfigError("stage 需要 --rclone-remote（例如 onedrive:remote-sensing-staging）")
    openlist_prefix = args.openlist_prefix or rcfg.get("openlist_prefix")
    targets, incomplete = load_target_batch(
        target=args.target,
        list_file=args.list_file,
        allow_http=args.allow_http,
    )
    if incomplete:
        raise SourceError(f"清单仍有 {incomplete} 项未完成，请使用原始完整计划生成转存包")
    summary = generate_colab_stage_bundle(
        targets,
        out_dir=args.out_dir,
        rclone_remote=remote,
        openlist_prefix=openlist_prefix,
        force=args.force,
        input_path=args.list_file,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def _cmd_pull(args: argparse.Namespace) -> int:
    cfg = load_effective_config(args.config)
    relay_name = args.relay or cfg.get("default_relay") or "cf-proxy"
    file_concurrency = int(args.file_concurrency)
    if not 1 <= file_concurrency <= 8:
        raise ConfigError("--file-concurrency 必须在 1..8 之间")
    chunk_mib = parse_chunk_mib(args.chunk_mib) if args.chunk_mib is not None else parse_chunk_mib(cfg.get("chunk_mib"))
    concurrency = (
        args.concurrency if args.concurrency is not None else int(cfg.get("concurrency", DEFAULT_CONCURRENCY))
    )
    if not 1 <= concurrency <= 16:
        raise ConfigError("concurrency 必须在 1..16 之间")
    retries = args.retries if args.retries is not None else int(cfg.get("retries", DEFAULT_RETRIES))
    if not 0 <= retries <= 5:
        raise ConfigError("--retries 必须在 0..5 之间")
    file_concurrency = min(file_concurrency, concurrency)
    storage_mode = args.storage_mode

    headers = build_upstream_headers(
        bearer_file=args.upstream_bearer_file,
        bearer_env=args.upstream_bearer_env,
        cookie_file=args.upstream_cookie_file,
        extra_headers=args.upstream_header,
    )
    targets, incomplete = load_target_batch(
        target=_resolve_target_arg(args),
        list_file=args.list_file,
        allow_http=args.allow_http,
        headers=headers,
    )

    if incomplete:
        message = f"上游转存仍有 {incomplete} 项未完成"
        if not args.continue_on_error:
            raise SourceError(message + "，如需仅拉取可用项，请传 --continue-on-error")
        print(message + "，仅拉取已确认项", file=sys.stderr)

    def finish(report: dict[str, Any]) -> int:
        if incomplete:
            report["incomplete_count"] = incomplete
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 1 if incomplete or report.get("failed") else 0

    if args.output is not None and (len(targets) != 1 or args.out_dir is not None):
        raise ConfigError("--output 仅适用于单个目标，且不能与 --out-dir 同用")
    if args.expected_size is not None or args.expected_sha256 is not None:
        if len(targets) != 1:
            raise ConfigError("--expected-size 和 --expected-sha256 仅适用于单个目标，批量请在清单中逐项填写")
        item = targets[0]
        size = args.expected_size
        digest = validate_sha256(args.expected_sha256) if args.expected_sha256 is not None else None
        if size is not None and not 0 <= size < 2**64:
            raise ConfigError("--expected-size 必须是非负整数字节数")
        if size is not None and item.expected_size not in (None, size):
            raise ConfigError("--expected-size 与清单冲突")
        if digest and item.expected_sha256 not in (None, digest):
            raise ConfigError("--expected-sha256 与清单冲突")
        targets[0] = replace(item, expected_size=size if size is not None else item.expected_size,
                             expected_sha256=digest or item.expected_sha256)
    if args.require_sha256 and any(not item.expected_sha256 for item in targets):
        raise ConfigError("--require-sha256 要求每个目标都有预期 SHA-256，尚未开始下载")

    cf_token = (
        _resolve_cf_token(args, cfg, relay_name, required=True)
        if relay_name in ("cf-proxy", "cf-r2")
        else None
    )
    http_client = _make_http_client(args, cfg, cf_token=cf_token)
    relay = _build_relay(args, cfg, http_client, cf_token=cf_token)
    if len(targets) == 1 and args.out_dir is None:
        single_out = (
            args.output.expanduser().absolute()
            if args.output is not None
            else Path.cwd() / (targets[0].output_name or "download.bin")
        )
        if args.skip_existing:
            skip_rep = _check_skip_existing(single_out, targets[0], relay)
            if skip_rep is not None:
                return finish(skip_rep)
        report = relay.pull(
            targets[0],
            single_out,
            chunk_mib=chunk_mib,
            concurrency=concurrency,
            retries=retries,
            storage_mode=storage_mode,
        )
        return finish(report)

    if args.out_dir is None:
        raise ConfigError("批量清单下载请提供 --out-dir")

    out_dir = args.out_dir.expanduser().resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    planned: list[tuple[int, SourceTarget, Path]] = []
    seen_dests: set[Path] = set()
    for idx, item in enumerate(targets, 1):
        name = item.output_name or f"item_{idx:04d}.bin"
        dest = out_dir / name
        key = out_dir / output_name_key(name)
        if key in seen_dests:
            raise SourceError(f"批量清单存在重复输出文件名: {name}")
        seen_dests.add(key)
        planned.append((idx, item, dest))

    failure_path = _failure_path(out_dir, args.failed_manifest, seen_dests) if args.continue_on_error else None
    global_sem = BatchSlots(concurrency) if file_concurrency > 1 else None
    per_file_streams = max(1, concurrency // file_concurrency) if (file_concurrency > 1 and relay_name == "colab-rclone") else concurrency
    multi_prefix = file_concurrency > 1

    def _run_one(idx: int, item: SourceTarget, dest: Path) -> tuple[int, str, dict[str, Any]]:
        try:
            if args.skip_existing:
                skip_rep = _check_skip_existing(dest, item, relay)
                if skip_rep is not None:
                    return idx, "skipped", skip_rep
            prefix = f"[{dest.name}] " if multi_prefix else ""
            rep = relay.pull(
                item,
                dest,
                chunk_mib=chunk_mib,
                concurrency=per_file_streams,
                retries=retries,
                storage_mode=storage_mode,
                shared_semaphore=global_sem,
                progress_prefix=prefix,
            )
            return idx, "completed", rep
        except (DownloadError, SourceError, ConfigError, OSError) as exc:
            if not args.continue_on_error:
                raise
            return idx, "failed", {
                "target": item.source,
                "output": str(dest),
                "error": str(exc),
                "_manifest_item": _failure_to_manifest_item(item, str(exc)),
            }

    outcomes: list[tuple[int, str, dict[str, Any]]] = []
    if file_concurrency == 1:
        for idx, item, dest in planned:
            outcomes.append(_run_one(idx, item, dest))
    else:
        assert global_sem is not None
        outcomes.extend(bounded_map(lambda row: _run_one(*row), planned, file_concurrency, global_sem.cancelled))

    outcomes.sort(key=lambda t: t[0])
    reports: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    failed_manifest_items: list[dict[str, Any]] = []

    for _idx, kind, data in outcomes:
        if kind == "completed":
            reports.append(data)
        elif kind == "skipped":
            skipped.append(data)
        else:
            mi = data.pop("_manifest_item", None)
            failures.append(data)
            if mi is not None:
                failed_manifest_items.append(mi)

    summary: dict[str, Any] = {
        "completed": reports,
        "skipped": skipped,
        "failed": failures,
    }
    if failures:
        assert failure_path is not None
        _write_failures(failure_path, failed_manifest_items)
        summary["failed_manifest"] = str(failure_path)

    return finish(summary)


def _cmd_openlist_query(args: argparse.Namespace, *, mode: str) -> int:
    cfg = load_effective_config(args.config)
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
    if args.list_file is not None:
        if args.out_dir is None or args.expected_size is not None or args.expected_sha256 is not None:
            raise ConfigError("verify --list 需要 --out-dir，预期大小和摘要请在清单中逐项填写")
        result = verify_manifest(args.list_file, args.out_dir, require_sha256=args.require_sha256)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["ok"] else 1
    if args.out_dir is not None or args.require_sha256:
        raise ConfigError("--out-dir 和 --require-sha256 仅适用于 verify --list")
    if args.expected_sha256 is not None:
        validate_sha256(args.expected_sha256)
    if args.expected_size is not None and not 0 <= args.expected_size < 2**64:
        raise ConfigError("--expected-size 必须是非负整数字节数")
    file_path = args.file.expanduser().absolute()
    if file_path.is_symlink() or not file_path.is_file():
        raise DownloadError(f"待校验路径不是普通文件: {file_path}")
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
    dest = config_output_path(args.output, args.force)
    template = template_text("config.example.json")
    write_private_text(dest, template, replace=args.force)
    print(f"已生成配置文件模板: {dest}")
    return 0


def _cmd_setup(args: argparse.Namespace) -> int:
    edge_race_opt: bool | None = None
    if args.edge_race:
        edge_race_opt = True
    elif args.no_edge_race:
        edge_race_opt = False
    result, code = run_setup(
        output=args.output,
        force=args.force,
        non_interactive=args.non_interactive,
        relay=args.relay,
        worker_url=args.worker_url,
        cf_token_file=args.cf_token_file,
        cf_token_stdin=args.cf_token_stdin,
        base_url=args.base_url,
        username=args.username,
        password_file=args.password_file,
        password_stdin=args.password_stdin,
        rclone_remote=args.rclone_remote,
        concurrency=args.concurrency,
        edge_race=edge_race_opt,
        skip_check=args.skip_check,
        allow_http=args.allow_http,
    )
    if args.non_interactive:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return code


def _cmd_edge_check(args: argparse.Namespace) -> int:
    cfg = load_effective_config(args.config)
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
    cfg = load_effective_config(args.config)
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
    cf_token = _resolve_cf_token(args, cfg, "cf-proxy" if cf_proxy_cfg else "cf-r2", required=False)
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

    p_setup = sub.add_parser("setup", help="交互式或非交互式配置向导（写入 0600 凭据与 config.json）")
    p_setup.add_argument("--output", type=Path, default=default_config_path())
    p_setup.add_argument("--force", action="store_true")
    p_setup.add_argument("--non-interactive", action="store_true")
    p_setup.add_argument("--relay", choices=RELAY_CHOICES, default=None)
    p_setup.add_argument("--worker-url", default=None)
    p_setup.add_argument("--cf-token-file", type=Path, default=None)
    p_setup.add_argument("--cf-token-stdin", action="store_true")
    p_setup.add_argument("--base-url", default=None)
    p_setup.add_argument("--username", default=None)
    p_setup.add_argument("--password-file", type=Path, default=None)
    p_setup.add_argument("--password-stdin", action="store_true")
    p_setup.add_argument("--rclone-remote", default=None)
    p_setup.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    p_setup.add_argument("--edge-race", action="store_true")
    p_setup.add_argument("--no-edge-race", action="store_true")
    p_setup.add_argument("--skip-check", action="store_true")
    p_setup.add_argument("--allow-http", action="store_true")

    p_probe = sub.add_parser("probe", help="探测数据源大小、HTTP Range 支持与中转状态")
    _add_common_http_args(p_probe)
    _add_source_args(p_probe)

    p_stage = sub.add_parser("stage", help="生成 Colab + rclone 异步转存任务包")
    p_stage.add_argument("--config", type=Path, default=None)
    p_stage.add_argument("--rclone-remote", default=None, help="目标 rclone 远端，如 onedrive:staging")
    p_stage.add_argument("--openlist-prefix", default=None, help="对应的 OpenList 挂载目录前缀")
    p_stage.add_argument("--out-dir", type=Path, default=Path("./drill-stage-bundle"))
    p_stage.add_argument("--force", action="store_true", help="允许更新现有任务包文件，始终保留输入清单")
    p_stage.add_argument("--allow-http", action="store_true")
    src_stage = p_stage.add_mutually_exclusive_group(required=True)
    src_stage.add_argument("--target", default=None)
    src_stage.add_argument("--list", dest="list_file", type=Path, default=None)

    p_pull = sub.add_parser("pull", help="通过选定中转模块断点并发下载到本地")
    _add_common_http_args(p_pull)
    _add_source_args(p_pull)
    p_pull.add_argument("--output", type=Path, default=None, help="单文件本地保存路径")
    p_pull.add_argument("--out-dir", type=Path, default=None, help="批量或单文件保存目录")
    p_pull.add_argument("--expected-size", type=int, help="单文件预期字节数，与清单不一致时中止")
    p_pull.add_argument("--expected-sha256", help="单文件预期 SHA-256，校验通过才交付")
    p_pull.add_argument("--chunk-mib", default=None, help="分块大小 MiB（默认 auto 按文件大小自适应，或 1..2048 整数）")
    p_pull.add_argument("--storage-mode", choices=STORAGE_CHOICES, default="auto", help="落盘模式：auto/direct（1x 磁盘偏移直写，默认）/parts（旧分块模式）")
    p_pull.add_argument("--concurrency", type=int, default=None)
    p_pull.add_argument("--file-concurrency", type=int, default=1, help="批量清单并发文件数（1..8，受全局 --concurrency 信号量限制）")
    p_pull.add_argument("--retries", type=int, default=None)
    p_pull.add_argument("--require-sha256", action="store_true", help="下载前检查所有目标都有预期 SHA-256，缺一即停止")
    p_pull.add_argument("--skip-existing", action="store_true", help="跳过已存在且通过校验的文件（幂等续跑）")
    p_pull.add_argument("--failed-manifest", type=Path, default=None, help="自定义失败条目回吐清单路径（默认 <out-dir>/failed_manifest.json）")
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
    verify_mode = p_verify.add_mutually_exclusive_group(required=True)
    verify_mode.add_argument("--file", type=Path, help="单文件路径")
    verify_mode.add_argument("--list", dest="list_file", type=Path, help="JSON 清单或保存的 pull JSON 报告")
    p_verify.add_argument("--out-dir", type=Path, help="清单文件所在的本地数据目录")
    p_verify.add_argument("--require-sha256", action="store_true", help="缺少预期 SHA-256 的条目也判为失败")
    p_verify.add_argument("--expected-size", type=int, default=None)
    p_verify.add_argument("--expected-sha256", default=None)

    p_init = sub.add_parser("init-config", help="初始化本地脱敏配置文件模板")
    p_init.add_argument("--output", type=Path, default=default_config_path())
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
        if args.command == "setup":
            return _cmd_setup(args)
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
