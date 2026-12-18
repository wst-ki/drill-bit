"""Configuration and secret loading helpers (never log or expose secret values)."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any


class ConfigError(Exception):
    """Raised when configuration or credential input is invalid."""


DEFAULT_CHUNK_MIB = 128
DEFAULT_CONCURRENCY = 4
DEFAULT_MAX_R2_INFLIGHT_GIB = 5.0
DEFAULT_RETRIES = 2
DEFAULT_TIMEOUT_SECONDS = 300
DEFAULT_LOW_SPEED_LIMIT = 1024
DEFAULT_LOW_SPEED_TIME = 30


def default_config_path() -> Path:
    """Return the default user config location (~/.config/drill-bit/config.json)."""
    return Path("~/.config/drill-bit/config.json").expanduser()


def parse_chunk_mib(value: Any) -> int | None:
    """Parse chunk_mib setting ('auto' or None -> None; integer 1..2048 -> int)."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ConfigError("chunk_mib 必须为 'auto' 或 1..2048 的整数")
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped or stripped.lower() == "auto":
            return None
        try:
            num = int(stripped)
        except ValueError as exc:
            raise ConfigError(f"无效的 chunk_mib 值: {value}（需为 'auto' 或 1..2048 整数）") from exc
    elif isinstance(value, int):
        num = value
    else:
        raise ConfigError(f"无效的 chunk_mib 值: {value}（需为 'auto' 或 1..2048 整数）")

    if not 1 <= num <= 2048:
        raise ConfigError("chunk_mib 整数范围必须为 1..2048")
    return num


def load_json_config(path: Path | None) -> dict[str, Any]:
    """Load optional JSON configuration file."""
    if path is None:
        return {}
    expanded = path.expanduser()
    if not expanded.is_file():
        raise ConfigError(f"配置文件不存在: {expanded}")
    try:
        data = json.loads(expanded.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ConfigError(f"无法解析配置文件: {expanded}") from exc
    if not isinstance(data, dict):
        raise ConfigError("配置文件根节点必须是 JSON 对象")
    return data


def load_effective_config(explicit_path: Path | None) -> dict[str, Any]:
    """Load config with precedence: explicit --config > DRILL_CONFIG > default ~/.config/drill-bit/config.json."""
    if explicit_path is not None:
        return load_json_config(explicit_path)
    if os.environ.get("DRILL_NO_DEFAULT_CONFIG") == "1":
        return {}
    env_cfg = os.environ.get("DRILL_CONFIG", "").strip()
    if env_cfg:
        return load_json_config(Path(env_cfg))
    default_path = default_config_path()
    if default_path.is_file():
        return load_json_config(default_path)
    return {}


def read_secret(
    *,
    file_path: Path | None = None,
    use_stdin: bool = False,
    env_name: str | None = None,
    required: bool = False,
    label: str = "凭据",
) -> str | None:
    """Load a secret from a file, non-interactive stdin, or environment variable."""
    sources = sum([file_path is not None, use_stdin, bool(env_name and os.environ.get(env_name))])
    if file_path is not None and use_stdin:
        raise ConfigError(f"{label}不能同时指定文件与 stdin")

    value: str | None = None
    if file_path is not None:
        expanded = file_path.expanduser()
        if expanded.is_symlink():
            raise ConfigError(f"{label}文件不得为软链接")
        if not expanded.is_file():
            raise ConfigError(f"{label}文件不存在: {expanded}")
        value = expanded.read_text(encoding="utf-8").rstrip("\r\n")
    elif use_stdin:
        if sys.stdin.isatty():
            raise ConfigError(f"{label}的 stdin 模式仅允许管道输入，禁止交互终端输入")
        value = sys.stdin.read().rstrip("\r\n")
    elif env_name:
        env_val = os.environ.get(env_name)
        if env_val:
            value = env_val.rstrip("\r\n")

    if value is not None:
        if not value or "\n" in value or "\r" in value:
            raise ConfigError(f"{label}格式无效（为空或包含换行符）")
        return value
    if required and sources == 0:
        raise ConfigError(_missing_secret_msg(label, env_name))
    return None


def _missing_secret_msg(label: str, env_name: str | None) -> str:
    if env_name:
        return f"缺少{label}：请通过文件、stdin 或环境变量 {env_name} 提供"
    return f"缺少{label}：请通过文件或 stdin 提供"
