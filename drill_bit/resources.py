"""Locate the shared templates in either a checkout or an installed wheel."""
from __future__ import annotations

from pathlib import Path

from .config import ConfigError


def template_text(relative_path: str) -> str:
    package = Path(__file__).resolve().parent
    for root in (package / "_resources", package.parent):
        source = root / relative_path
        if source.is_file():
            return source.read_text(encoding="utf-8")
    raise ConfigError(f"缺少模板 {relative_path}，请检查安装包是否完整")
