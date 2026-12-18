"""Colab + rclone two-stage relay adapter (generates staging bundle & supports local rclone pull)."""
from __future__ import annotations

import json
import shutil
import subprocess
import threading
import time
from pathlib import Path

from ..client import DownloadError, sha256_file
from ..manifest import StageManifest, StagedItem, write_manifest
from ..source import SourceTarget, is_rclone_remote_path
from .base import ProbeInfo, RelayAdapter


def generate_colab_stage_bundle(
    targets: list[SourceTarget],
    *,
    out_dir: Path,
    rclone_remote: str,
    openlist_prefix: str | None = None,
) -> dict:
    """Emit urls.txt, a runnable Colab snippet/script, and a skeleton manifest plan."""
    dest = out_dir.expanduser().resolve()
    dest.mkdir(parents=True, exist_ok=True)
    urls_path = dest / "urls.txt"
    url_lines = [t.source for t in targets]
    urls_path.write_text("\n".join(url_lines) + "\n", encoding="utf-8")

    stage_template = Path(__file__).resolve().parents[2] / "relays" / "colab-rclone" / "drill_stage.py"
    copied_script = dest / "drill_stage.py"
    if stage_template.is_file():
        copied_script.write_text(stage_template.read_text(encoding="utf-8"), encoding="utf-8")

    manifest_preview = StageManifest(
        relay_hint="openlist" if openlist_prefix else "rclone",
        remote_target=rclone_remote,
        items=[
            StagedItem(
                source_url=t.source,
                staged_path=(
                    f"{openlist_prefix.rstrip('/')}/{t.output_name or 'file.bin'}"
                    if openlist_prefix
                    else f"{rclone_remote.rstrip('/')}/{t.output_name or 'file.bin'}"
                ),
                output_name=t.output_name or "file.bin",
                size=t.expected_size,
                sha256=t.expected_sha256,
            )
            for t in targets
        ],
    )
    preview_path = write_manifest(dest / "stage_plan.json", manifest_preview)

    cmd_hint = (
        f"python3 drill_stage.py --urls-file urls.txt --remote {rclone_remote}"
        + (f" --openlist-prefix {openlist_prefix}" if openlist_prefix else "")
        + " --workers 2 --skip-existing --sync-remote-manifest --continue-on-error --manifest-out staged_manifest.json"
    )
    colab_url = "https://colab.research.google.com/github/wst-ki/drill-bit/blob/main/relays/colab-rclone/drill_stage.ipynb"
    instructions = dest / "RUN_IN_COLAB.md"
    instructions.write_text(
        "# Colab Stage 操作步骤\n\n"
        f"> **推荐一键方式**：打开 [{colab_url}]({colab_url})，按表单上传 `urls.txt`（或 `stage_plan.json`）并运行即可。\n\n"
        "## 手动方式\n\n"
        "1. 将 `urls.txt` 与 `drill_stage.py` 上传至 Colab（确保已在 Colab 配置好 `rclone`）。\n"
        "2. 在 Colab Notebook cell 中运行：\n\n"
        "```bash\n"
        "!curl -fsSL https://rclone.org/install.sh | sudo bash\n"
        f"!{cmd_hint}\n"
        "```\n\n"
        "3. 将生成的 `staged_manifest.json` 拉回本机后，执行：\n\n"
        "```bash\n"
        + (
            "drill pull --relay openlist --base-url https://your-openlist.example.com "
            "--password-file ~/.config/drill-bit/openlist.pass --edge-race "
            "--list staged_manifest.json --out-dir ./downloads --skip-existing --file-concurrency 2\n"
            if openlist_prefix
            else f"drill pull --relay colab-rclone --rclone-remote {rclone_remote} "
            "--list staged_manifest.json --out-dir ./downloads --skip-existing --file-concurrency 2 --concurrency 4\n"
        )
        + "```\n",
        encoding="utf-8",
    )
    return {
        "stage_bundle_dir": str(dest),
        "urls_file": str(urls_path),
        "stage_plan": str(preview_path),
        "instructions": str(instructions),
        "items": len(targets),
    }


class ColabRcloneRelay(RelayAdapter):
    name = "colab-rclone"

    def __init__(self, *, rclone_remote: str | None = None) -> None:
        if rclone_remote is not None:
            cleaned = rclone_remote.strip()
            if not cleaned or ":" not in cleaned or cleaned.startswith("-"):
                raise DownloadError("colab-rclone 需要有效的 rclone remote 路径（如 onedrive:staging）")
            self.remote: str | None = cleaned.rstrip("/")
        else:
            self.remote = None

    def _remote_path(self, target: SourceTarget) -> str:
        if target.kind == "rclone" or is_rclone_remote_path(target.source):
            return target.source
        if not self.remote:
            raise DownloadError(
                "colab-rclone 需要 --rclone-remote（例如 onedrive:staging）或直接传入 rclone 路径 --target 'onedrive:staging/file.tif'"
            )
        if target.source.startswith("/"):
            return f"{self.remote}/{Path(target.source).name}"
        return f"{self.remote}/{target.output_name or 'download.bin'}"

    def probe(self, target: SourceTarget) -> ProbeInfo:
        remote_src = self._remote_path(target)
        size = target.expected_size
        rclone_bin = shutil.which("rclone")
        if rclone_bin:
            proc = subprocess.run(
                [rclone_bin, "lsjson", "--stat", remote_src],
                capture_output=True,
                text=True,
            )
            if proc.returncode != 0:
                err_tail = (proc.stderr or proc.stdout or "").strip()[:300]
                raise DownloadError(f"rclone 探测失败（exit {proc.returncode}）: {err_tail}")
            try:
                meta = json.loads(proc.stdout)
            except ValueError as exc:
                raise DownloadError("rclone lsjson --stat 返回无效 JSON") from exc
            if isinstance(meta, dict):
                if meta.get("IsDir"):
                    raise DownloadError(f"rclone 目标是目录而非文件: {remote_src}")
                if isinstance(meta.get("Size"), int) and meta["Size"] >= 0:
                    size = meta["Size"]
        return ProbeInfo(
            relay=self.name,
            target=remote_src,
            size=size,
            ranged=True,
            note="rclone direct remote (OneDrive/GDrive/S3)",
        )

    def pull(
        self,
        target: SourceTarget,
        output: Path,
        *,
        chunk_mib: int | None = None,
        concurrency: int = 4,
        retries: int = 2,
        storage_mode: str = "auto",
        shared_semaphore: threading.Semaphore | None = None,
        progress_prefix: str = "",
    ) -> dict:
        rclone_bin = shutil.which("rclone")
        if not rclone_bin:
            raise DownloadError("本地未安装 rclone；可改用 --relay openlist 经 OpenList+CF 域名拉取，或先安装 rclone")
        dest = Path(output).absolute()
        if dest.exists() or dest.is_symlink():
            raise DownloadError(f"目标已存在，拒绝覆盖: {dest}")
        if not dest.parent.is_dir():
            raise DownloadError(f"目标父目录不存在: {dest.parent}")

        remote_src = self._remote_path(target)
        started = time.monotonic()
        proc = subprocess.run(
            [
                rclone_bin,
                "copyto",
                remote_src,
                str(dest),
                "--multi-thread-cutoff",
                "16M",
                "--multi-thread-streams",
                str(concurrency),
                "--retries",
                str(max(1, retries + 1)),
                "--low-level-retries",
                "5",
            ],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            err_tail = (proc.stderr or proc.stdout or "").strip()[:300]
            raise DownloadError(f"rclone 拉取失败（exit {proc.returncode}）: {err_tail}")
        actual_size = dest.stat().st_size
        if target.expected_size is not None and actual_size != target.expected_size:
            raise DownloadError(f"rclone 文件大小不符：期望 {target.expected_size}，实际 {actual_size}")
        actual_sha = sha256_file(dest)
        if target.expected_sha256 and actual_sha.lower() != target.expected_sha256.lower():
            raise DownloadError(f"rclone 文件 SHA-256 不符：期望 {target.expected_sha256}，实际 {actual_sha}")
        elapsed = time.monotonic() - started
        return {
            "output": str(dest),
            "bytes": actual_size,
            "size_MB": round(actual_size / 1_000_000, 6),
            "sha256": actual_sha,
            "expected_sha256_verified": bool(target.expected_sha256),
            "seconds_this_run": round(elapsed, 3),
            "concurrency": concurrency,
            "chunk_mib": chunk_mib,
            "chunk_mode": "rclone",
            "storage_mode": "rclone",
            "download_MBps": round(actual_size / 1_000_000 / elapsed, 3) if elapsed > 0 else None,
            "download_MiBps": round(actual_size / 1_048_576 / elapsed, 3) if elapsed > 0 else None,
            "mode": "rclone",
        }
