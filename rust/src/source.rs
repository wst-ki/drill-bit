use std::collections::HashMap;
use std::path::Path;

use serde::Deserialize;
use url::Url;

use crate::config::read_secret;
use crate::error::{DrillError, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetKind {
    Http,
    OpenList,
    Rclone,
}

pub fn is_rclone_remote_path(raw: &str) -> bool {
    let item = raw.trim();
    if item.is_empty()
        || item.contains("://")
        || item.contains('\\')
        || item.contains('\n')
        || item.contains('\r')
        || item.chars().any(|c| (c as u32) < 32)
    {
        return false;
    }
    let Some((remote, rest)) = item.split_once(':') else {
        return false;
    };
    let mut chars = remote.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphanumeric() || first == '_') {
        return false;
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-')) {
        return false;
    }
    if remote.len() == 1 && (rest.starts_with('/') || rest.starts_with('\\')) {
        return false;
    }
    !rest.trim_start_matches('/').is_empty()
}

#[derive(Debug, Clone)]
pub struct SourceTarget {
    pub kind: TargetKind,
    pub source: String,
    pub output_name: Option<String>,
    pub expected_size: Option<u64>,
    pub expected_sha256: Option<String>,
    pub headers: HashMap<String, String>,
}

pub fn validate_sha256(value: &str) -> Result<String> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DrillError::Source(
            "SHA-256 必须是 64 位十六进制字符串".to_string(),
        ));
    }
    Ok(value.to_ascii_lowercase())
}

pub(crate) fn validate_output_name(name: String) -> Result<String> {
    if name.trim().is_empty()
        || matches!(name.as_str(), "." | "..")
        || name.contains(['/', '\\', ':'])
        || name.chars().any(|c| (c as u32) < 32)
    {
        return Err(DrillError::Source(
            "output_name 必须是单个有效文件名，不得包含路径".to_string(),
        ));
    }
    Ok(name)
}

/// Reserve case variants together on platforms with case-insensitive defaults.
pub(crate) fn output_name_key(name: &str) -> String {
    if cfg!(any(windows, target_os = "macos")) {
        name.to_lowercase()
    } else {
        name.to_owned()
    }
}

pub fn validate_url(raw: &str, allow_http: bool, label: &str) -> Result<String> {
    let trimmed = raw.trim();
    let authority = trimmed
        .split_once("://")
        .and_then(|(_, rest)| rest.split(['/', '?', '#']).next())
        .unwrap_or("");
    if authority.is_empty() || trimmed.contains('\\') || trimmed.chars().any(|c| (c as u32) < 32) {
        return Err(DrillError::Source(format!(
            "{label} 包含无效主机、端口或控制字符"
        )));
    }
    let parsed = Url::parse(trimmed).map_err(|_| {
        let scheme_hint = if allow_http { "HTTP(S)" } else { "HTTPS" };
        DrillError::Source(format!("{label} 必须是有效的 {scheme_hint} 地址"))
    })?;
    let scheme_ok = parsed.scheme() == "https" || (allow_http && parsed.scheme() == "http");
    if !scheme_ok || parsed.host_str().is_none() || parsed.port() == Some(0) {
        let scheme_hint = if allow_http { "HTTP(S)" } else { "HTTPS" };
        return Err(DrillError::Source(format!(
            "{label} 必须是有效的 {scheme_hint} 地址"
        )));
    }
    if authority.contains('@') || !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(DrillError::Source(format!(
            "{label} 不得在 URL 中内嵌用户名或密码"
        )));
    }
    Ok(trimmed.to_string())
}

pub fn validate_base_origin(raw: &str, allow_http: bool, label: &str) -> Result<String> {
    let cleaned = validate_url(raw.trim().trim_end_matches('/'), allow_http, label)?;
    let parsed = Url::parse(&cleaned).map_err(|_| {
        let scheme_hint = if allow_http { "HTTP(S)" } else { "HTTPS" };
        DrillError::Source(format!("{label} 必须是有效的 {scheme_hint} 域名"))
    })?;
    let scheme_ok = parsed.scheme() == "https" || (allow_http && parsed.scheme() == "http");
    if !scheme_ok || parsed.host_str().is_none() {
        let scheme_hint = if allow_http { "HTTP(S)" } else { "HTTPS" };
        return Err(DrillError::Source(format!(
            "{label} 必须是有效的 {scheme_hint} 域名"
        )));
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.path(), "" | "/")
    {
        return Err(DrillError::Source(format!(
            "{label} 必须是无凭据、无路径与查询参数的根域名"
        )));
    }
    Ok(cleaned)
}

pub fn infer_output_name(source: &str) -> Result<String> {
    let raw_name = if source.starts_with('/') {
        source
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or("")
            .to_string()
    } else if is_rclone_remote_path(source) {
        let (_, rest) = source.trim().split_once(':').unwrap();
        rest.trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or("")
            .to_string()
    } else {
        let parsed =
            Url::parse(source).map_err(|_| DrillError::Source("无法解析来源路径".to_string()))?;
        // Keep the original spelling (including CJK and existing percent escapes)
        // for the filename shared with Python. URL normalisation is for transport only.
        let path = source
            .split(['?', '#'])
            .next()
            .and_then(|s| s.split_once("://"))
            .and_then(|(_, rest)| rest.split_once('/'))
            .map_or(parsed.path(), |(_, raw_path)| raw_path)
            .trim_end_matches('/');
        if path.is_empty() && matches!(parsed.scheme(), "http" | "https") {
            return Ok("download.bin".to_string());
        }
        path.rsplit('/').next().unwrap_or("").to_string()
    };
    if raw_name.is_empty()
        || raw_name == "."
        || raw_name == ".."
        || raw_name.contains('/')
        || raw_name.contains('\\')
    {
        return Err(DrillError::Source(
            "无法从来源推断安全的文件名，请在清单中指定 output_name".to_string(),
        ));
    }
    validate_output_name(raw_name)
}

pub fn build_upstream_headers(
    bearer_file: Option<&Path>,
    bearer_env: Option<&str>,
    cookie_file: Option<&Path>,
    extra_headers: &[String],
) -> Result<HashMap<String, String>> {
    let mut headers = HashMap::new();
    if let Some(token) = read_secret(bearer_file, false, bearer_env, false, "源站 Bearer Token")?
    {
        headers.insert("Authorization".to_string(), format!("Bearer {token}"));
    }
    if let Some(cookie) = read_secret(cookie_file, false, None, false, "源站 Cookie")? {
        headers.insert("Cookie".to_string(), cookie);
    }
    for raw in extra_headers {
        let Some((k, v)) = raw.split_once(':') else {
            return Err(DrillError::Source(
                "自定义请求头格式须为 'Name: Value'".to_string(),
            ));
        };
        let key_clean = k.trim();
        let val_clean = v.trim();
        if key_clean.is_empty() || val_clean.contains('\n') || val_clean.contains('\r') {
            return Err(DrillError::Source("自定义请求头包含非法字符".to_string()));
        }
        headers.insert(key_clean.to_string(), val_clean.to_string());
    }
    Ok(headers)
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ManifestFile {
    Wrapped {
        items: Vec<ManifestEntry>,
        #[serde(default)]
        incomplete_count: u64,
    },
    List(Vec<ManifestEntry>),
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ManifestEntry {
    Str(String),
    Obj {
        staged_path: Option<String>,
        url: Option<String>,
        source_url: Option<String>,
        output_name: Option<String>,
        output: Option<String>,
        size: Option<u64>,
        sha256: Option<String>,
    },
}

pub fn load_targets(
    target: Option<&str>,
    list_file: Option<&Path>,
    allow_http: bool,
    headers: &HashMap<String, String>,
) -> Result<Vec<SourceTarget>> {
    load_target_batch(target, list_file, allow_http, headers).map(|(targets, _)| targets)
}

pub(crate) fn load_target_batch(
    target: Option<&str>,
    list_file: Option<&Path>,
    allow_http: bool,
    headers: &HashMap<String, String>,
) -> Result<(Vec<SourceTarget>, u64)> {
    if target.is_some() == list_file.is_some() {
        return Err(DrillError::Source(
            "请二选一提供单个目标（URL 或 OpenList 路径）或批量清单文件".to_string(),
        ));
    }
    if let Some(single) = target {
        return Ok((vec![parse_single_target(single, allow_http, headers)?], 0));
    }
    let path = crate::config::expand_tilde(list_file.expect("checked"));
    if !path.is_file() {
        return Err(DrillError::Source(format!(
            "清单文件不存在: {}",
            path.display()
        )));
    }
    let raw_text = std::fs::read_to_string(&path)?;
    let raw_text = raw_text.trim_start_matches('\u{feff}');
    let trimmed = raw_text.trim_start();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        return parse_json_manifest(raw_text, allow_http, headers);
    }
    let mut targets = Vec::new();
    for line in raw_text.lines() {
        let item = line.trim();
        if item.is_empty() || item.starts_with('#') {
            continue;
        }
        targets.push(parse_single_target(item, allow_http, headers)?);
    }
    if targets.is_empty() {
        return Err(DrillError::Source(format!(
            "清单文件为空: {}",
            path.display()
        )));
    }
    Ok((targets, 0))
}

fn parse_single_target(
    raw: &str,
    allow_http: bool,
    headers: &HashMap<String, String>,
) -> Result<SourceTarget> {
    let item = raw.trim();
    if item.starts_with('/') {
        return Ok(SourceTarget {
            kind: TargetKind::OpenList,
            source: item.to_string(),
            output_name: Some(infer_output_name(item)?),
            expected_size: None,
            expected_sha256: None,
            headers: headers.clone(),
        });
    }
    if is_rclone_remote_path(item) {
        return Ok(SourceTarget {
            kind: TargetKind::Rclone,
            source: item.to_string(),
            output_name: Some(infer_output_name(item)?),
            expected_size: None,
            expected_sha256: None,
            headers: headers.clone(),
        });
    }
    let url = validate_url(item, allow_http, "URL")?;
    let name = infer_output_name(&url)?;
    Ok(SourceTarget {
        kind: TargetKind::Http,
        source: url,
        output_name: Some(name),
        expected_size: None,
        expected_sha256: None,
        headers: headers.clone(),
    })
}

fn parse_json_manifest(
    raw_text: &str,
    allow_http: bool,
    headers: &HashMap<String, String>,
) -> Result<(Vec<SourceTarget>, u64)> {
    let parsed: ManifestFile = serde_json::from_str(raw_text)
        .map_err(|_| DrillError::Source("JSON 清单解析失败".to_string()))?;
    let (entries, incomplete) = match parsed {
        ManifestFile::Wrapped {
            items,
            incomplete_count,
        } => (items, incomplete_count),
        ManifestFile::List(items) => (items, 0),
    };
    if entries.is_empty() {
        return Err(DrillError::Source(
            "JSON 清单必须包含非空 items 列表".to_string(),
        ));
    }
    let mut targets = Vec::with_capacity(entries.len());
    for entry in entries {
        match entry {
            ManifestEntry::Str(s) => {
                targets.push(parse_single_target(&s, allow_http, headers)?);
            }
            ManifestEntry::Obj {
                staged_path,
                url,
                source_url,
                output_name,
                output,
                size,
                sha256,
            } => {
                let (kind, src) = if let Some(sp) =
                    staged_path.as_ref().filter(|s| s.starts_with('/'))
                {
                    (TargetKind::OpenList, sp.clone())
                } else if let Some(sp) = staged_path.as_ref().filter(|s| is_rclone_remote_path(s)) {
                    (TargetKind::Rclone, sp.trim().to_string())
                } else if let Some(u) = url.or(source_url) {
                    (TargetKind::Http, validate_url(&u, allow_http, "URL")?)
                } else {
                    return Err(DrillError::Source(
                        "JSON 清单条目缺少 url / source_url / staged_path".to_string(),
                    ));
                };
                let out_name = match output_name.or(output) {
                    Some(n) => validate_output_name(n)?,
                    None => infer_output_name(&src)?,
                };
                targets.push(SourceTarget {
                    kind,
                    source: src,
                    output_name: Some(out_name),
                    expected_size: size,
                    expected_sha256: sha256.as_deref().map(validate_sha256).transpose()?,
                    headers: headers.clone(),
                });
            }
        }
    }
    Ok((targets, incomplete))
}
