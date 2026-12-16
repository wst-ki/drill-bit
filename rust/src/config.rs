use std::collections::HashMap;
use std::io::{IsTerminal, Read};
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::{DrillError, Result};

pub const DEFAULT_CHUNK_MIB: usize = 128;
pub const DEFAULT_CONCURRENCY: usize = 4;
pub const DEFAULT_MAX_R2_INFLIGHT_GIB: f64 = 5.0;
pub const DEFAULT_RETRIES: usize = 2;
pub const DEFAULT_TIMEOUT_SECONDS: u64 = 300;
pub const DEFAULT_LOW_SPEED_LIMIT: u64 = 1024;
pub const DEFAULT_LOW_SPEED_TIME: u64 = 30;

#[derive(Debug, Default, Deserialize)]
pub struct AppConfig {
    pub default_relay: Option<String>,
    pub chunk_mib: Option<usize>,
    pub concurrency: Option<usize>,
    pub max_r2_inflight_gib: Option<f64>,
    pub retries: Option<usize>,
    pub timeout_seconds: Option<u64>,
    pub low_speed_limit: Option<u64>,
    pub low_speed_time: Option<u64>,
    #[serde(default)]
    pub relays: HashMap<String, RelayConfig>,
}

#[derive(Debug, Default, Deserialize, Clone)]
pub struct RelayConfig {
    pub worker_url: Option<String>,
    pub token_env: Option<String>,
    pub resolve_ip: Option<String>,
    pub base_url: Option<String>,
    pub username: Option<String>,
    pub password_file: Option<String>,
    pub rclone_remote: Option<String>,
    pub openlist_prefix: Option<String>,
}

pub fn expand_tilde(path: &Path) -> PathBuf {
    let s = path.to_string_lossy();
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
            return PathBuf::from(home).join(rest);
        }
    } else if s == "~" {
        if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
            return PathBuf::from(home);
        }
    }
    path.to_path_buf()
}

pub fn load_json_config(path: Option<&Path>) -> Result<AppConfig> {
    let Some(raw_path) = path else {
        return Ok(AppConfig::default());
    };
    let expanded = expand_tilde(raw_path);
    if !expanded.is_file() {
        return Err(DrillError::Config(format!(
            "配置文件不存在: {}",
            expanded.display()
        )));
    }
    let text = std::fs::read_to_string(&expanded)
        .map_err(|_| DrillError::Config(format!("无法读取配置文件: {}", expanded.display())))?;
    serde_json::from_str(&text)
        .map_err(|_| DrillError::Config(format!("无法解析配置文件: {}", expanded.display())))
}

pub fn read_secret(
    file_path: Option<&Path>,
    use_stdin: bool,
    env_name: Option<&str>,
    required: bool,
    label: &str,
) -> Result<Option<String>> {
    if file_path.is_some() && use_stdin {
        return Err(DrillError::Config(format!(
            "{label}不能同时指定文件与 stdin"
        )));
    }

    let value: Option<String> = if let Some(path) = file_path {
        let expanded = expand_tilde(path);
        let meta = std::fs::symlink_metadata(&expanded).map_err(|_| {
            DrillError::Config(format!("{label}文件不存在: {}", expanded.display()))
        })?;
        if meta.file_type().is_symlink() {
            return Err(DrillError::Config(format!("{label}文件不得为软链接")));
        }
        if !meta.is_file() {
            return Err(DrillError::Config(format!(
                "{label}文件不存在: {}",
                expanded.display()
            )));
        }
        let raw = std::fs::read_to_string(&expanded)?;
        Some(raw.trim_end_matches(&['\r', '\n'][..]).to_string())
    } else if use_stdin {
        if std::io::stdin().is_terminal() {
            return Err(DrillError::Config(format!(
                "{label}的 stdin 模式仅允许管道输入，禁止交互终端输入"
            )));
        }
        let mut buf = String::new();
        std::io::stdin().read_to_string(&mut buf)?;
        Some(buf.trim_end_matches(&['\r', '\n'][..]).to_string())
    } else if let Some(name) = env_name {
        match std::env::var(name) {
            Ok(v) if !v.is_empty() => Some(v.trim_end_matches(&['\r', '\n'][..]).to_string()),
            _ => None,
        }
    } else {
        None
    };

    if let Some(v) = value {
        if v.is_empty() || v.contains('\n') || v.contains('\r') {
            return Err(DrillError::Config(format!(
                "{label}格式无效（为空或包含换行符）"
            )));
        }
        return Ok(Some(v));
    }

    if required {
        return match env_name {
            Some(env) => Err(DrillError::Config(format!(
                "缺少{label}：请通过文件、stdin 或环境变量 {env} 提供"
            ))),
            None => Err(DrillError::Config(format!(
                "缺少{label}：请通过文件或 stdin 提供"
            ))),
        };
    }
    Ok(None)
}
