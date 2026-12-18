use std::collections::HashMap;
use std::io::{IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize};

use crate::error::{DrillError, Result};

pub const DEFAULT_CHUNK_MIB: usize = 128;
pub const DEFAULT_CONCURRENCY: usize = 4;
pub const DEFAULT_MAX_R2_INFLIGHT_GIB: f64 = 5.0;
pub const DEFAULT_RETRIES: usize = 2;
pub const DEFAULT_TIMEOUT_SECONDS: u64 = 300;
pub const DEFAULT_LOW_SPEED_LIMIT: u64 = 1024;
pub const DEFAULT_LOW_SPEED_TIME: u64 = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkSizeSetting {
    Auto,
    Fixed(usize),
}

impl ChunkSizeSetting {
    pub fn as_option(self) -> Option<usize> {
        match self {
            ChunkSizeSetting::Auto => None,
            ChunkSizeSetting::Fixed(n) => Some(n),
        }
    }
}

impl FromStr for ChunkSizeSetting {
    type Err = DrillError;

    fn from_str(s: &str) -> Result<Self> {
        let trimmed = s.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
            return Ok(ChunkSizeSetting::Auto);
        }
        let n: usize = trimmed.parse().map_err(|_| {
            DrillError::Config(format!("无效的 chunk_mib 值: {s}（需为 'auto' 或 1..2048 整数）"))
        })?;
        if !(1..=2048).contains(&n) {
            return Err(DrillError::Config(
                "chunk_mib 整数范围必须为 1..2048".to_string(),
            ));
        }
        Ok(ChunkSizeSetting::Fixed(n))
    }
}

impl<'de> Deserialize<'de> for ChunkSizeSetting {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawChunk {
            Str(String),
            Num(u64),
        }

        match RawChunk::deserialize(deserializer)? {
            RawChunk::Str(s) => s.parse().map_err(serde::de::Error::custom),
            RawChunk::Num(n) => {
                if !(1..=2048).contains(&n) {
                    return Err(serde::de::Error::custom("chunk_mib 整数范围必须为 1..2048"));
                }
                Ok(ChunkSizeSetting::Fixed(n as usize))
            }
        }
    }
}

impl Serialize for ChunkSizeSetting {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            ChunkSizeSetting::Auto => serializer.serialize_str("auto"),
            ChunkSizeSetting::Fixed(n) => serializer.serialize_u64(*n as u64),
        }
    }
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct AppConfig {
    pub default_relay: Option<String>,
    pub chunk_mib: Option<ChunkSizeSetting>,
    pub concurrency: Option<usize>,
    pub edge_race: Option<bool>,
    pub max_r2_inflight_gib: Option<f64>,
    pub retries: Option<usize>,
    pub timeout_seconds: Option<u64>,
    pub low_speed_limit: Option<u64>,
    pub low_speed_time: Option<u64>,
    #[serde(default)]
    pub relays: HashMap<String, RelayConfig>,
}

#[derive(Debug, Default, Deserialize, Serialize, Clone)]
pub struct RelayConfig {
    pub worker_url: Option<String>,
    pub token_file: Option<String>,
    pub token_env: Option<String>,
    pub resolve_ip: Option<String>,
    pub base_url: Option<String>,
    pub username: Option<String>,
    pub password_file: Option<String>,
    pub rclone_remote: Option<String>,
    pub openlist_prefix: Option<String>,
    pub pull_via: Option<String>,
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

pub fn default_config_path() -> PathBuf {
    expand_tilde(Path::new("~/.config/drill-bit/config.json"))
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

pub fn load_effective_config(explicit_path: Option<&Path>) -> Result<AppConfig> {
    if let Some(p) = explicit_path {
        return load_json_config(Some(p));
    }
    if std::env::var("DRILL_NO_DEFAULT_CONFIG").ok().as_deref() == Some("1") {
        return Ok(AppConfig::default());
    }
    if let Ok(env_cfg) = std::env::var("DRILL_CONFIG") {
        let trimmed = env_cfg.trim();
        if !trimmed.is_empty() {
            return load_json_config(Some(Path::new(trimmed)));
        }
    }
    let def_path = default_config_path();
    if def_path.is_file() {
        return load_json_config(Some(&def_path));
    }
    Ok(AppConfig::default())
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
