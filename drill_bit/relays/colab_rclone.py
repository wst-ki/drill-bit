"""Colab + rclone two-stage relay adapter (generates staging bundle & supports local rclone pull)."""
from __future__ import annotations

import json
import shlex
import shutil
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from ..client import DownloadError, check_batch_cancelled, publish_file, reject_checkpoint_for_fallback, sha256_file
from ..manifest import StageManifest, StagedItem, write_manifest, write_private_text
from ..resources import template_text
from ..source import SourceTarget, is_rclone_remote_path
from .base import ProbeInfo, RelayAdapter


def generate_colab_stage_bundle(
    targets: list[SourceTarget],
    *,
    out_dir: Path,
    rclone_remote: str,
    openlist_prefix: str | None = None,
    force: bool = False,
    input_path: Path | None = None,
) -> dict:
    """Emit urls.txt, a runnable Colab snippet/script, and a skeleton manifest plan."""
    if not targets or any(t.kind != "http" for t in targets):
        raise DownloadError("stage 需要 HTTP(S) 源地址")
    if not is_rclone_remote_path(rclone_remote.rstrip("/") + "/file"):
        raise DownloadError("stage 需要有效的 rclone remote 路径")
    if openlist_prefix is not None and not openlist_prefix.startswith("/"):
        raise DownloadError("--openlist-prefix 必须以 / 开头")
    script = template_text("relays/colab-rclone/drill_stage.py")
    dest = out_dir.expanduser().resolve()
    dest.mkdir(parents=True, exist_ok=True)
    protected = input_path.expanduser().resolve() if input_path else None
    for name in ("urls.txt", "drill_stage.py", "stage_plan.json", "RUN_IN_COLAB.md"):
        path = dest / name
        if path.is_symlink() or path == protected or (path.exists() and not path.is_file()):
            raise DownloadError(f"转存任务包路径与输入文件或非普通文件冲突: {path}")
        if path.exists() and not force:
            raise DownloadError(f"任务包文件已存在: {path}，请使用新目录或 --force")
    urls_path = dest / "urls.txt"
    url_lines = [t.source for t in targets]
    write_private_text(urls_path, "\n".join(url_lines) + "\n", replace=force)

    copied_script = dest / "drill_stage.py"
    write_private_text(copied_script, script, replace=force)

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
    preview_path = write_manifest(dest / "stage_plan.json", manifest_preview, replace=force)

    cmd_hint = (
        f"python3 drill_stage.py --urls-file stage_plan.json --remote {shlex.quote(rclone_remote)}"
        + (f" --openlist-prefix {shlex.quote(openlist_prefix)}" if openlist_prefix else "")
        + " --workers 2 --skip-existing --sync-remote-manifest --continue-on-error --manifest-out staged_manifest.json"
    )
    colab_url = "https://colab.research.google.com/github/wst-ki/drill-bit/blob/main/relays/colab-rclone/drill_stage.ipynb"
    instructions = dest / "RUN_IN_COLAB.md"
    write_private_text(
        instructions,
        "# Colab Stage 操作步骤\n\n"
        f"> 打开 [{colab_url}]({colab_url})，上传 `stage_plan.json` 以保留文件名、大小和 SHA-256。\n\n"
        "## 手动方式\n\n"
        "1. 将 `stage_plan.json` 与 `drill_stage.py` 上传至 Colab，先配置好 `rclone`。\n"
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
            else f"drill pull --relay colab-rclone --rclone-remote {shlex.quote(rclone_remote)} "
            "--list staged_manifest.json --out-dir ./downloads --skip-existing --file-concurrency 2 --concurrency 4\n"
        )
        + "```\n",
        replace=force,
    )
    return {
        "stage_bundle_dir": str(dest),
        "urls_file": str(urls_path),
        "stage_plan": str(preview_path),
        "stage_script": str(copied_script),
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
        size = None
        rclone_bin = shutil.which("rclone")
        if not rclone_bin:
            raise DownloadError("本地未安装 rclone，无法探测远端文件")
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
        if not isinstance(meta, dict) or meta.get("IsDir") is not False:
            raise DownloadError(f"rclone 目标不是有效文件: {remote_src}")
        if type(meta.get("Size")) is int and meta["Size"] >= 0:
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
        check_batch_cancelled(shared_semaphore)
        reject_checkpoint_for_fallback(dest)
        started = time.monotonic()
        with tempfile.TemporaryDirectory(prefix=".drill-rclone-", dir=dest.parent) as tmp:
            staged = Path(tmp) / "download"
            proc = subprocess.run(
                [rclone_bin, "copyto", remote_src, str(staged),
                 "--multi-thread-cutoff", "16M", "--multi-thread-streams", str(concurrency),
                 "--retries", str(max(1, retries + 1)), "--low-level-retries", "5"],
                capture_output=True,
                text=True,
            )
            if proc.returncode != 0:
                err_tail = (proc.stderr or proc.stdout or "").strip()[:300]
                raise DownloadError(f"rclone 拉取失败（exit {proc.returncode}）: {err_tail}")
            if staged.is_symlink() or not staged.is_file():
                raise DownloadError("rclone 未返回普通文件")
            actual_size = staged.stat().st_size
            if target.expected_size is not None and actual_size != target.expected_size:
                raise DownloadError(f"rclone 文件大小不符：期望 {target.expected_size}，实际 {actual_size}")
            actual_sha = sha256_file(staged)
            if target.expected_sha256 and actual_sha.lower() != target.expected_sha256.lower():
                raise DownloadError(f"rclone 文件 SHA-256 不符：期望 {target.expected_sha256}，实际 {actual_sha}")
            check_batch_cancelled(shared_semaphore)
            reject_checkpoint_for_fallback(dest)
            publish_file(staged, dest)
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
            "new_completed_bytes": actual_size,
            "resumed_bytes": 0,
            "download_MBps": round(actual_size / 1_000_000 / elapsed, 3) if elapsed > 0 else None,
            "download_MiBps": round(actual_size / 1_048_576 / elapsed, 3) if elapsed > 0 else None,
            "mode": "rclone",
        }
