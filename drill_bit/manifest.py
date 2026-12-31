"""Two-stage manifest contract bridging stage (e.g. colab-rclone) and pull."""
from __future__ import annotations

import json
import os
import tempfile
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .client import DownloadError, publish_file


@dataclass
class StagedItem:
    source_url: str
    staged_path: str
    output_name: str
    size: int | None = None
    sha256: str | None = None


@dataclass
class StageManifest:
    relay_hint: str
    remote_target: str
    items: list[StagedItem] = field(default_factory=list)
    version: int = 1
    created_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    )

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "created_at": self.created_at,
            "relay_hint": self.relay_hint,
            "remote_target": self.remote_target,
            "items": [asdict(item) for item in self.items],
        }


def write_private_text(path: Path, text: str, *, replace: bool) -> Path:
    """Keep signed URLs and configuration private, including during partial writes."""
    dest = path.expanduser().absolute()
    dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if dest.is_symlink() or (dest.exists() and not dest.is_file()):
        raise DownloadError(f"拒绝写入软链接或非普通文件: {dest}")
    fd, name = tempfile.mkstemp(prefix=".drill-stage-", dir=dest.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(text)
        if replace:
            os.replace(name, dest)
        else:
            publish_file(Path(name), dest)
    finally:
        Path(name).unlink(missing_ok=True)
    return dest


def write_manifest(path: Path, manifest: StageManifest, *, replace: bool = True) -> Path:
    """Atomically persist a stage manifest JSON file."""
    return write_private_text(path, json.dumps(manifest.to_dict(), ensure_ascii=False, indent=2), replace=replace)
