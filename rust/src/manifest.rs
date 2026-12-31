use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::client::{publish_file, PendingFile};
use crate::config::expand_tilde;
use crate::error::{DrillError, Result};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagedItem {
    pub source_url: String,
    pub staged_path: String,
    pub output_name: String,
    pub size: Option<u64>,
    pub sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageManifest {
    pub version: u32,
    pub created_at: String,
    pub relay_hint: String,
    pub remote_target: String,
    pub items: Vec<StagedItem>,
}

impl StageManifest {
    pub fn new(relay_hint: String, remote_target: String, items: Vec<StagedItem>) -> Self {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Self {
            version: 1,
            created_at: format_utc_epoch(secs),
            relay_hint,
            remote_target,
            items,
        }
    }
}

fn format_utc_epoch(secs: u64) -> String {
    // Civil date from Unix epoch (Howard Hinnant algorithm) without external chrono dep.
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let s = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let yr = y + if mo <= 2 { 1 } else { 0 };
    format!("{yr:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
}

pub fn write_manifest(path: &Path, manifest: &StageManifest) -> Result<PathBuf> {
    let text = serde_json::to_string_pretty(manifest)
        .map_err(|e| DrillError::Config(format!("清单序列化失败: {e}")))?;
    write_private_text(path, &text, true)
}

pub(crate) fn write_private_text(path: &Path, text: &str, replace: bool) -> Result<PathBuf> {
    let expanded = expand_tilde(path);
    let abs = if expanded.is_absolute() {
        expanded
    } else {
        std::env::current_dir()?.join(expanded)
    };
    if let Some(parent) = abs.parent() {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(parent)?;
    }
    if abs.is_symlink() || (abs.exists() && !abs.is_file()) {
        return Err(DrillError::Download(format!(
            "拒绝写入软链接或非普通文件: {}",
            abs.display()
        )));
    }
    let tmp = PendingFile::new(&abs, "stage")?;
    std::fs::write(&tmp.0, text)?;
    if replace {
        std::fs::rename(&tmp.0, &abs)?;
    } else {
        publish_file(&tmp.0, &abs)?;
    }
    Ok(abs)
}
