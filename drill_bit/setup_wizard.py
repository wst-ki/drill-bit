"""Interactive & scriptable `drill setup` configuration wizard (stores 0600 secrets outside config.json)."""
from __future__ import annotations

import getpass
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from .config import (
    DEFAULT_CONCURRENCY,
    DEFAULT_LOW_SPEED_LIMIT,
    DEFAULT_LOW_SPEED_TIME,
    DEFAULT_MAX_R2_INFLIGHT_GIB,
    DEFAULT_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    ConfigError,
    read_secret,
)
from .doctor import DEFAULT_DOCTOR_TARGET, format_doctor_report, run_doctor
from .manifest import write_private_text
from .source import validate_base_origin

RELAY_MENU: tuple[tuple[str, str], ...] = (
    ("cf-proxy", "Cloudflare Worker 零 R2 流式透传（推荐，免绑卡，速度最快）"),
    ("cf-r2", "Cloudflare Worker + R2 分块缓冲（峰值 <= 5 GiB）"),
    ("colab-rclone", "零 CF / 零域名 OneDrive + rclone 直拉"),
    ("openlist", "OpenList 挂载网盘 + 自定义 CF 域名"),
    ("direct", "无中转直连（仅海外或国内友好源站）"),
)


def config_output_path(output: Path, force: bool, *inputs: Path | None) -> Path:
    """Check all output conflicts before writing a sibling credential file."""
    dest = output.expanduser().absolute()
    if dest.is_symlink() or (dest.exists() and not dest.is_file()):
        raise ConfigError(f"配置文件必须是普通文件: {dest}")
    if dest.name.casefold() in ("transit.token", "openlist.pass") or any(
        p is not None and p.expanduser().resolve() == dest.resolve() for p in inputs
    ):
        raise ConfigError("配置文件路径不能与凭据文件相同")
    if dest.exists() and not force:
        raise ConfigError(f"配置文件已存在，拒绝覆盖: {dest}（可用 --force 覆盖）")
    return dest


def _save_credential(dest: Path, content: str, source: Path | None, force: bool) -> None:
    if dest.exists() and not force:
        if (source is not None and not dest.is_symlink() and source.expanduser().resolve() == dest.resolve()
                and (os.name == "nt" or not dest.stat().st_mode & 0o077)):
            return
        raise ConfigError(f"凭据文件已存在，请使用新目录或 --force: {dest}")
    write_private_text(dest, content + "\n", replace=force)


def _prompt(text: str, default: str = "") -> str:
    suffix = f" [{default}]" if default else ""
    try:
        raw = input(f"{text}{suffix}: ").strip()
    except EOFError:
        return default
    return raw if raw else default


def _prompt_bool(text: str, default: bool = True) -> bool:
    hint = "Y/n" if default else "y/N"
    raw = _prompt(f"{text} ({hint})", "").lower()
    if not raw:
        return default
    return raw in ("y", "yes", "1", "true")


def _detect_rclone_remotes() -> list[str]:
    if not shutil.which("rclone"):
        return []
    proc = subprocess.run(["rclone", "listremotes"], capture_output=True, text=True)
    if proc.returncode != 0:
        return []
    return [line.strip() for line in proc.stdout.splitlines() if line.strip().endswith(":")]


def run_setup(
    *,
    output: Path,
    force: bool = False,
    non_interactive: bool = False,
    relay: str | None = None,
    worker_url: str | None = None,
    cf_token_file: Path | None = None,
    cf_token_stdin: bool = False,
    base_url: str | None = None,
    username: str | None = None,
    password_file: Path | None = None,
    password_stdin: bool = False,
    rclone_remote: str | None = None,
    concurrency: int = DEFAULT_CONCURRENCY,
    edge_race: bool | None = None,
    skip_check: bool = False,
    allow_http: bool = False,
) -> tuple[dict[str, Any], int]:
    dest = config_output_path(output, force, cf_token_file, password_file)
    if not 1 <= concurrency <= 16:
        raise ConfigError("concurrency 必须在 1..16 之间")

    interactive = (not non_interactive) and sys.stdin.isatty()

    chosen_relay = relay
    if not chosen_relay:
        if not interactive:
            raise ConfigError("非交互模式下必须指定 --relay")
        print("\n=== drill-bit 快速配置向导 ===")
        print("1) 选择默认中转模块：")
        for idx, (name, desc) in enumerate(RELAY_MENU, 1):
            print(f"  {idx}. {name:<13} - {desc}")
        raw_choice = _prompt("输入编号或名称", "1")
        if raw_choice.isdigit() and 1 <= int(raw_choice) <= len(RELAY_MENU):
            chosen_relay = RELAY_MENU[int(raw_choice) - 1][0]
        else:
            chosen_relay = raw_choice
    if chosen_relay not in {item[0] for item in RELAY_MENU}:
        raise ConfigError(f"不支持的中转模块: {chosen_relay}")

    cfg_dir = dest.parent
    token_file_saved: Path | None = None
    password_file_saved: Path | None = None
    cf_token_val: str | None = None
    eff_worker_url: str | None = None
    eff_openlist_url: str | None = None
    eff_edge_race = edge_race if edge_race is not None else (chosen_relay in ("cf-proxy", "cf-r2", "openlist"))

    relays_cfg: dict[str, Any] = {}

    if chosen_relay in ("cf-proxy", "cf-r2"):
        raw_url = worker_url
        if not raw_url and interactive:
            raw_url = _prompt("2) 输入 Cloudflare Worker 自定义域名（如 https://drill.example.com）")
        if not raw_url:
            raise ConfigError(f"{chosen_relay} 需要 --worker-url")
        eff_worker_url = validate_base_origin(raw_url, allow_http=allow_http, label="worker-url")

        cf_token_val = read_secret(
            file_path=cf_token_file,
            use_stdin=cf_token_stdin,
            env_name="DRILL_CF_TOKEN",
            required=False,
            label="CF Worker TRANSIT_TOKEN",
        )
        if cf_token_val is None and interactive:
            entered = getpass.getpass("输入 TRANSIT_TOKEN（掩码输入，将保存至 0600 文件，不会写入 config.json）: ").strip()
            if entered:
                cf_token_val = entered
        if cf_token_val is not None:
            if "\n" in cf_token_val or "\r" in cf_token_val or not cf_token_val:
                raise ConfigError("CF Worker TRANSIT_TOKEN 格式无效")
            token_file_saved = cfg_dir / "transit.token"
            _save_credential(token_file_saved, cf_token_val, cf_token_file, force)
        elif not non_interactive:
            raise ConfigError("缺少 CF Worker TRANSIT_TOKEN")

        if interactive and edge_race is None:
            eff_edge_race = _prompt_bool("3) 是否默认启用 --edge-race 自动优选边缘 IP？", True)

        rcfg: dict[str, Any] = {
            "worker_url": eff_worker_url,
            "token_env": "DRILL_CF_TOKEN",
            "resolve_ip": None,
        }
        if token_file_saved is not None:
            rcfg["token_file"] = str(token_file_saved)
        relays_cfg[chosen_relay] = rcfg

    elif chosen_relay == "openlist":
        raw_url = base_url
        if not raw_url and interactive:
            raw_url = _prompt("2) 输入 OpenList 实例域名（如 https://openlist.example.com）")
        if not raw_url:
            raise ConfigError("openlist 需要 --base-url")
        eff_openlist_url = validate_base_origin(raw_url, allow_http=allow_http, label="openlist-base-url")

        eff_user = username or (_prompt("OpenList 用户名", "admin") if interactive else "admin")
        pw_val = read_secret(
            file_path=password_file,
            use_stdin=password_stdin,
            env_name=None,
            required=False,
            label="OpenList 密码",
        )
        if pw_val is None and interactive:
            entered = getpass.getpass("输入 OpenList 密码（掩码输入，将保存至 0600 文件）: ").strip()
            if entered:
                pw_val = entered
        if pw_val is not None:
            password_file_saved = cfg_dir / "openlist.pass"
            _save_credential(password_file_saved, pw_val, password_file, force)

        if interactive and edge_race is None:
            eff_edge_race = _prompt_bool("3) 是否默认启用 --edge-race 自动优选边缘 IP？", True)

        rcfg = {
            "base_url": eff_openlist_url,
            "username": eff_user,
            "resolve_ip": None,
        }
        if password_file_saved is not None:
            rcfg["password_file"] = str(password_file_saved)
        relays_cfg["openlist"] = rcfg

    elif chosen_relay == "colab-rclone":
        remotes = _detect_rclone_remotes()
        if interactive:
            if remotes:
                print(f"检测到本机 rclone 远端：{', '.join(remotes)}")
            else:
                print("提示：本机未检测到 rclone 或尚未配置远端（如需零 CF 直拉请先安装并配置 rclone）。")
        raw_remote = rclone_remote
        if not raw_remote and interactive:
            default_r = f"{remotes[0]}remote-sensing-staging" if remotes else "onedrive:remote-sensing-staging"
            raw_remote = _prompt("2) 输入默认 rclone 远端路径（如 onedrive:remote-sensing-staging）", default_r)
        if not raw_remote or ":" not in raw_remote:
            raise ConfigError("colab-rclone 需要有效的 --rclone-remote（例如 onedrive:remote-sensing-staging）")
        eff_edge_race = False
        relays_cfg["colab-rclone"] = {
            "rclone_remote": raw_remote.strip().rstrip("/"),
            "pull_via": "rclone",
            "openlist_prefix": None,
        }

    elif chosen_relay == "direct":
        eff_edge_race = False
        if interactive:
            raw_c = _prompt("2) 输入默认并发线程数 (1..16)", str(concurrency))
            if raw_c.isdigit() and 1 <= int(raw_c) <= 16:
                concurrency = int(raw_c)

    config_data: dict[str, Any] = {
        "default_relay": chosen_relay,
        "chunk_mib": "auto",
        "concurrency": concurrency,
        "edge_race": eff_edge_race,
        "max_r2_inflight_gib": DEFAULT_MAX_R2_INFLIGHT_GIB,
        "retries": DEFAULT_RETRIES,
        "timeout_seconds": DEFAULT_TIMEOUT_SECONDS,
        "low_speed_limit": DEFAULT_LOW_SPEED_LIMIT,
        "low_speed_time": DEFAULT_LOW_SPEED_TIME,
        "relays": relays_cfg,
    }
    write_private_text(dest, json.dumps(config_data, ensure_ascii=False, indent=2) + "\n", replace=force)

    result: dict[str, Any] = {
        "config_path": str(dest),
        "default_relay": chosen_relay,
        "edge_race": eff_edge_race,
        "concurrency": concurrency,
        "token_file": str(token_file_saved) if token_file_saved else None,
        "password_file": str(password_file_saved) if password_file_saved else None,
        "next_command": "drill pull https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif",
    }

    if not skip_check and chosen_relay in ("cf-proxy", "cf-r2", "openlist"):
        report, doc_rc = run_doctor(
            worker_url=eff_worker_url,
            cf_token=cf_token_val,
            cf_token_env="DRILL_CF_TOKEN",
            openlist_url=eff_openlist_url,
            target=DEFAULT_DOCTOR_TARGET,
            skip_direct=True,
            timeout=6,
            allow_http=allow_http,
        )
        result["doctor_ok"] = doc_rc == 0
        if not non_interactive:
            print("")
            print(format_doctor_report(report))

    if not non_interactive:
        print(f"\n配置已写入: {dest} (0600)")
        if token_file_saved:
            print(f"令牌已写入: {token_file_saved} (0600，未嵌入 config.json)")
        if password_file_saved:
            print(f"密码已写入: {password_file_saved} (0600，未嵌入 config.json)")
        print(f"下一步可直接执行一行命令拉取：\n  {result['next_command']}")

    return result, 0
