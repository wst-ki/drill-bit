use std::collections::HashSet;
use std::net::IpAddr;
use std::path::Path;
use std::time::Instant;

use reqwest::Method;
use serde::Serialize;
use tokio::task::JoinSet;

use crate::client::HttpClient;
use crate::config::expand_tilde;
use crate::error::{DrillError, Result};
use crate::source::validate_base_origin;

pub const DEFAULT_CF_EDGE_CANDIDATES: &[&str] = &[
    "141.101.115.1",
    "104.18.32.7",
    "104.16.132.229",
    "172.67.68.1",
    "162.159.135.234",
    "104.17.5.14",
    "108.162.192.1",
    "188.114.96.1",
];

#[derive(Debug, Clone, Serialize)]
pub struct EdgeProbeResult {
    pub ip: String,
    pub ok: bool,
    pub status: u16,
    pub latency_ms: Option<f64>,
    pub error: String,
}

pub fn load_edge_candidates(
    candidates: &[String],
    candidates_file: Option<&Path>,
) -> Result<Vec<String>> {
    let mut raw_items: Vec<String> = candidates.to_vec();
    if let Some(f) = candidates_file {
        let expanded = expand_tilde(f);
        if !expanded.is_file() {
            return Err(DrillError::Download(format!(
                "候选 IP 文件不存在: {}",
                expanded.display()
            )));
        }
        for line in std::fs::read_to_string(&expanded)?.lines() {
            let trimmed = line.trim();
            if !trimmed.is_empty() && !trimmed.starts_with('#') {
                raw_items.push(trimmed.to_string());
            }
        }
    }
    if raw_items.is_empty() {
        raw_items = DEFAULT_CF_EDGE_CANDIDATES
            .iter()
            .map(|s| s.to_string())
            .collect();
    }
    let mut deduped = Vec::new();
    let mut seen = HashSet::new();
    for item in raw_items {
        let addr: IpAddr = item
            .trim()
            .parse()
            .map_err(|_| DrillError::Download(format!("无效的候选 IP 地址: {item}")))?;
        let norm = addr.to_string();
        if seen.insert(norm.clone()) {
            deduped.push(norm);
        }
    }
    Ok(deduped)
}

pub async fn probe_edge_candidates(
    base_url: &str,
    candidates: Vec<String>,
    probe_path: &str,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
) -> Result<Vec<EdgeProbeResult>> {
    let origin = validate_base_origin(base_url, allow_http, "edge-base-url")?;
    let path = if probe_path.starts_with('/') {
        probe_path.to_string()
    } else {
        format!("/{probe_path}")
    };
    let target_url = format!("{origin}{path}");
    let ca_owned = ca_file.map(Path::to_path_buf);

    let mut set: JoinSet<EdgeProbeResult> = JoinSet::new();
    for ip in candidates {
        let url_clone = target_url.clone();
        let ca_clone = ca_owned.clone();
        set.spawn(async move {
            let client = match HttpClient::new(
                Some(&ip),
                timeout,
                0,
                0,
                ca_clone.as_deref(),
                allow_http,
                true,
            ) {
                Ok(c) => c,
                Err(e) => {
                    return EdgeProbeResult {
                        ip,
                        ok: false,
                        status: 0,
                        latency_ms: None,
                        error: e.to_string(),
                    };
                }
            };
            let started = Instant::now();
            match client
                .request(&url_clone, Method::GET, None, None, None, None, 64 * 1024, true)
                .await
            {
                Ok(resp) => {
                    let ms = (started.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
                    let ok = (200..400).contains(&resp.status);
                    EdgeProbeResult {
                        ip,
                        ok,
                        status: resp.status,
                        latency_ms: if ok { Some(ms) } else { None },
                        error: if ok {
                            String::new()
                        } else {
                            format!("status={}", resp.status)
                        },
                    }
                }
                Err(e) => EdgeProbeResult {
                    ip,
                    ok: false,
                    status: 0,
                    latency_ms: None,
                    error: e.to_string(),
                },
            }
        });
    }

    let mut results = Vec::new();
    while let Some(res) = set.join_next().await {
        if let Ok(item) = res {
            results.push(item);
        }
    }

    results.sort_by(|a, b| {
        a.ok.cmp(&b.ok)
            .reverse()
            .then_with(|| {
                a.latency_ms
                    .unwrap_or(f64::INFINITY)
                    .total_cmp(&b.latency_ms.unwrap_or(f64::INFINITY))
            })
            .then_with(|| a.ip.cmp(&b.ip))
    });
    Ok(results)
}

pub async fn select_best_edge_ip(
    base_url: &str,
    candidates: &[String],
    candidates_file: Option<&Path>,
    probe_path: &str,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
) -> Result<(String, Vec<EdgeProbeResult>)> {
    let ips = load_edge_candidates(candidates, candidates_file)?;
    let ranked =
        probe_edge_candidates(base_url, ips, probe_path, timeout, ca_file, allow_http).await?;
    if let Some(best) = ranked.iter().find(|r| r.ok) {
        return Ok((best.ip.clone(), ranked));
    }
    Err(DrillError::Download(
        "所有候选边缘 IP 均不可达；请检查网络或通过 --edge-candidates-file 提供可用 IP".to_string(),
    ))
}
