use std::path::Path;
use std::process::Command;
use std::time::Instant;

use serde_json::{json, Value};

use crate::client::{
    publish_file, reject_checkpoint_for_fallback, sha256_file, DownloadReport, DownloadTimings,
    PendingFile,
};
use crate::config::expand_tilde;
use crate::error::{DrillError, Result};
use crate::manifest::{write_private_text, StageManifest, StagedItem};
use crate::relays::ProbeInfo;
use crate::source::{is_rclone_remote_path, SourceTarget, TargetKind};

const EMBEDDED_DRILL_STAGE_PY: &str = include_str!("../../../relays/colab-rclone/drill_stage.py");

fn shell_arg(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

pub fn generate_colab_stage_bundle(
    targets: &[SourceTarget],
    out_dir: &Path,
    rclone_remote: &str,
    openlist_prefix: Option<&str>,
) -> Result<Value> {
    stage_bundle_with_options(
        targets,
        out_dir,
        rclone_remote,
        openlist_prefix,
        false,
        None,
    )
}

pub(crate) fn stage_bundle_with_options(
    targets: &[SourceTarget],
    out_dir: &Path,
    rclone_remote: &str,
    openlist_prefix: Option<&str>,
    force: bool,
    input_path: Option<&Path>,
) -> Result<Value> {
    if targets.is_empty() || targets.iter().any(|t| t.kind != TargetKind::Http) {
        return Err(DrillError::Download(
            "stage 需要 HTTP(S) 源地址".to_string(),
        ));
    }
    if !is_rclone_remote_path(&format!("{}/file", rclone_remote.trim_end_matches('/'))) {
        return Err(DrillError::Download(
            "stage 需要有效的 rclone remote 路径".to_string(),
        ));
    }
    if openlist_prefix.is_some_and(|p| !p.starts_with('/')) {
        return Err(DrillError::Download(
            "--openlist-prefix 必须以 / 开头".to_string(),
        ));
    }
    let dest = expand_tilde(out_dir);
    std::fs::create_dir_all(&dest)?;
    let abs_dest = std::path::absolute(dest)?;
    let protected = input_path
        .map(|p| expand_tilde(p).canonicalize())
        .transpose()?;
    for name in [
        "urls.txt",
        "drill_stage.py",
        "stage_plan.json",
        "RUN_IN_COLAB.md",
    ] {
        let path = abs_dest.join(name);
        let is_input = match protected.as_deref() {
            Some(input) if path.is_file() => path.canonicalize()? == input,
            _ => false,
        };
        if path.is_symlink() || is_input || (path.exists() && !path.is_file()) {
            return Err(DrillError::Download(format!(
                "转存任务包路径与输入文件或非普通文件冲突: {}",
                path.display()
            )));
        }
        if path.exists() && !force {
            return Err(DrillError::Download(format!(
                "任务包文件已存在: {}，请使用新目录或 --force",
                path.display()
            )));
        }
    }

    let urls_path = abs_dest.join("urls.txt");
    let urls_content = targets
        .iter()
        .map(|t| t.source.as_str())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    write_private_text(&urls_path, &urls_content, force)?;

    let script_path = abs_dest.join("drill_stage.py");
    write_private_text(&script_path, EMBEDDED_DRILL_STAGE_PY, force)?;

    let remote_trimmed = rclone_remote.trim_end_matches('/');
    let items: Vec<StagedItem> = targets
        .iter()
        .map(|t| {
            let name = t
                .output_name
                .clone()
                .unwrap_or_else(|| "file.bin".to_string());
            let staged_path = match openlist_prefix {
                Some(prefix) => format!("{}/{}", prefix.trim_end_matches('/'), name),
                None => format!("{remote_trimmed}/{name}"),
            };
            StagedItem {
                source_url: t.source.clone(),
                staged_path,
                output_name: name,
                size: t.expected_size,
                sha256: t.expected_sha256.clone(),
            }
        })
        .collect();

    let manifest = StageManifest::new(
        if openlist_prefix.is_some() {
            "openlist".to_string()
        } else {
            "rclone".to_string()
        },
        rclone_remote.to_string(),
        items,
    );
    let plan = serde_json::to_string_pretty(&manifest)
        .map_err(|e| DrillError::Config(format!("清单序列化失败: {e}")))?;
    let preview_path = write_private_text(&abs_dest.join("stage_plan.json"), &plan, force)?;

    let remote_arg = shell_arg(rclone_remote);
    let prefix_flag = openlist_prefix
        .map(|p| format!(" --openlist-prefix {}", shell_arg(p)))
        .unwrap_or_default();
    let cmd_hint = format!(
        "python3 drill_stage.py --urls-file stage_plan.json --remote {remote_arg}{prefix_flag} --workers 2 --skip-existing --sync-remote-manifest --continue-on-error --manifest-out staged_manifest.json"
    );
    let colab_url = "https://colab.research.google.com/github/wst-ki/drill-bit/blob/main/relays/colab-rclone/drill_stage.ipynb";
    let pull_hint = if openlist_prefix.is_some() {
        "drill pull --relay openlist --base-url https://your-openlist.example.com --password-file ~/.config/drill-bit/openlist.pass --edge-race --list staged_manifest.json --out-dir ./downloads --skip-existing --file-concurrency 2\n".to_string()
    } else {
        format!("drill pull --relay colab-rclone --rclone-remote {remote_arg} --list staged_manifest.json --out-dir ./downloads --skip-existing --file-concurrency 2 --concurrency 4\n")
    };
    let instructions_path = abs_dest.join("RUN_IN_COLAB.md");
    let instructions = format!(
        "# Colab Stage 操作步骤\n\n\
        > 打开 [{colab_url}]({colab_url})，上传 `stage_plan.json` 以保留文件名、大小和 SHA-256。\n\n\
        ## 手动方式\n\n\
        1. 将 `stage_plan.json` 与 `drill_stage.py` 上传至 Colab，先配置好 `rclone`。\n\
        2. 在 Colab Notebook cell 中运行：\n\n\
        ```bash\n\
        !curl -fsSL https://rclone.org/install.sh | sudo bash\n\
        !{cmd_hint}\n\
        ```\n\n\
        3. 将生成的 `staged_manifest.json` 拉回本机后，执行：\n\n\
        ```bash\n\
        {pull_hint}\
        ```\n"
    );
    write_private_text(&instructions_path, &instructions, force)?;

    Ok(json!({
        "stage_bundle_dir": abs_dest.display().to_string(),
        "urls_file": urls_path.display().to_string(),
        "stage_plan": preview_path.display().to_string(),
        "stage_script": script_path.display().to_string(),
        "instructions": instructions_path.display().to_string(),
        "items": targets.len(),
    }))
}

pub struct ColabRcloneRelay {
    pub remote: Option<String>,
}

impl ColabRcloneRelay {
    pub fn new(rclone_remote: Option<&str>) -> Result<Self> {
        let remote = match rclone_remote {
            Some(r) => {
                let cleaned = r.trim();
                if cleaned.is_empty() || !cleaned.contains(':') || cleaned.starts_with('-') {
                    return Err(DrillError::Download(
                        "colab-rclone 需要有效的 rclone remote 路径（如 onedrive:staging）"
                            .to_string(),
                    ));
                }
                Some(cleaned.trim_end_matches('/').to_string())
            }
            None => None,
        };
        Ok(Self { remote })
    }

    pub fn remote_path(&self, target: &SourceTarget) -> Result<String> {
        if target.kind == TargetKind::Rclone || is_rclone_remote_path(&target.source) {
            return Ok(target.source.clone());
        }
        let Some(base) = &self.remote else {
            return Err(DrillError::Download(
                "colab-rclone 需要 --rclone-remote（例如 onedrive:staging）或直接传入 rclone 路径 --target 'onedrive:staging/file.tif'"
                    .to_string(),
            ));
        };
        if target.source.starts_with('/') {
            let name = Path::new(&target.source)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("download.bin");
            return Ok(format!("{base}/{name}"));
        }
        let name = target.output_name.as_deref().unwrap_or("download.bin");
        Ok(format!("{base}/{name}"))
    }

    pub async fn probe(&self, target: &SourceTarget) -> Result<ProbeInfo> {
        let remote_src = self.remote_path(target)?;
        let mut size = None;
        let remote_for_cmd = remote_src.clone();
        let probe_cmd = tokio::task::spawn_blocking(move || {
            Command::new("rclone")
                .args(["lsjson", "--stat", &remote_for_cmd])
                .output()
        })
        .await
        .map_err(|e| DrillError::Download(format!("rclone 探测线程异常: {e}")))?;
        match probe_cmd {
            Ok(out) => {
                if !out.status.success() {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    let snippet: String = stderr.trim().chars().take(300).collect();
                    return Err(DrillError::Download(format!(
                        "rclone 探测失败（exit {:?}）: {snippet}",
                        out.status.code()
                    )));
                }
                let meta: Value = serde_json::from_slice(&out.stdout).map_err(|_| {
                    DrillError::Download("rclone lsjson --stat 返回无效 JSON".to_string())
                })?;
                if meta.get("IsDir").and_then(|v| v.as_bool()) != Some(false) {
                    return Err(DrillError::Download(format!(
                        "rclone 目标不是有效文件: {remote_src}"
                    )));
                }
                if let Some(s) = meta.get("Size").and_then(|v| v.as_u64()) {
                    size = Some(s);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(DrillError::Download(
                    "本地未安装 rclone，无法探测远端文件".to_string(),
                ));
            }
            Err(e) => return Err(e.into()),
        }
        Ok(ProbeInfo {
            relay: "colab-rclone".to_string(),
            target: remote_src,
            size,
            ranged: true,
            note: "rclone direct remote (OneDrive/GDrive/S3)".to_string(),
        })
    }

    pub async fn pull(
        &self,
        target: &SourceTarget,
        output: &Path,
        chunk_mib: Option<usize>,
        concurrency: usize,
        retries: usize,
    ) -> Result<DownloadReport> {
        let dest = if output.is_absolute() {
            output.to_path_buf()
        } else {
            std::env::current_dir()?.join(output)
        };
        if dest.exists() || std::fs::symlink_metadata(&dest).is_ok() {
            return Err(DrillError::Download(format!(
                "目标已存在，拒绝覆盖: {}",
                dest.display()
            )));
        }
        let parent = dest
            .parent()
            .ok_or_else(|| DrillError::Download(format!("目标父目录不存在: {}", dest.display())))?;
        if !parent.is_dir() {
            return Err(DrillError::Download(format!(
                "目标父目录不存在: {}",
                parent.display()
            )));
        }

        reject_checkpoint_for_fallback(&dest)?;
        let remote_src = self.remote_path(target)?;
        let started = Instant::now();
        let remote_for_cmd = remote_src.clone();
        let staged = PendingFile::new(&dest, "rclone")?;
        let dest_str = staged.0.to_string_lossy().into_owned();
        let retries_arg = retries.saturating_add(1).to_string();
        let conc_arg = concurrency.to_string();
        let output_res = tokio::task::spawn_blocking(move || {
            Command::new("rclone")
                .args([
                    "copyto",
                    &remote_for_cmd,
                    &dest_str,
                    "--ignore-times",
                    "--multi-thread-cutoff",
                    "16M",
                    "--multi-thread-streams",
                    &conc_arg,
                    "--retries",
                    &retries_arg,
                    "--low-level-retries",
                    "5",
                ])
                .output()
        })
        .await
        .map_err(|e| DrillError::Download(format!("rclone 执行线程异常: {e}")))?
        .map_err(|_| {
            DrillError::Download(
                "本地未安装 rclone；可改用 --relay openlist 经 OpenList+CF 域名拉取，或先安装 rclone"
                    .to_string(),
            )
        })?;
        if !output_res.status.success() {
            let stderr = String::from_utf8_lossy(&output_res.stderr);
            let snippet: String = stderr.trim().chars().take(300).collect();
            return Err(DrillError::Download(format!(
                "rclone 拉取失败（exit {:?}）: {snippet}",
                output_res.status.code()
            )));
        }

        let meta = std::fs::symlink_metadata(&staged.0)?;
        if !meta.is_file() {
            return Err(DrillError::Download("rclone 未返回普通文件".to_string()));
        }
        let actual_size = meta.len();
        if let Some(exp) = target.expected_size {
            if actual_size != exp {
                return Err(DrillError::Download(format!(
                    "rclone 文件大小不符：期望 {exp}，实际 {actual_size}"
                )));
            }
        }
        let dest_for_sha = staged.0.clone();
        let actual_sha = tokio::task::spawn_blocking(move || sha256_file(&dest_for_sha))
            .await
            .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??;
        if let Some(exp) = &target.expected_sha256 {
            if !actual_sha.eq_ignore_ascii_case(exp) {
                return Err(DrillError::Download(format!(
                    "rclone 文件 SHA-256 不符：期望 {exp}，实际 {actual_sha}"
                )));
            }
        }

        reject_checkpoint_for_fallback(&dest)?;
        publish_file(&staged.0, &dest)?;
        let elapsed = started.elapsed().as_secs_f64();
        let r3 = (elapsed * 1000.0).round() / 1000.0;
        let mbps = if elapsed > 0.0 {
            Some(((actual_size as f64) / 1_000_000.0 / elapsed * 1000.0).round() / 1000.0)
        } else {
            None
        };
        let mibps = if elapsed > 0.0 {
            Some(((actual_size as f64) / 1_048_576.0 / elapsed * 1000.0).round() / 1000.0)
        } else {
            None
        };

        Ok(DownloadReport {
            output: dest.display().to_string(),
            bytes: actual_size,
            size_mb: ((actual_size as f64) / 1_000_000.0 * 1_000_000.0).round() / 1_000_000.0,
            sha256: actual_sha,
            expected_sha256_verified: target.expected_sha256.is_some(),
            seconds_this_run: r3,
            concurrency,
            chunk_mib: chunk_mib.unwrap_or(0),
            chunk_mode: "rclone".to_string(),
            storage_mode: "rclone".to_string(),
            new_completed_bytes: actual_size,
            resumed_bytes: 0,
            download_mbps: mbps,
            download_mibps: mibps,
            timings: DownloadTimings {
                prepare_seconds: 0.0,
                download_seconds: r3,
                source_recheck_seconds: 0.0,
                merge_verify_seconds: 0.0,
                cleanup_seconds: 0.0,
            },
        })
    }
}
