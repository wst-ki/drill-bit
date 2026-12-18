use std::collections::{HashMap, HashSet};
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_mibps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_ms: Option<f64>,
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

fn build_speed_url(origin: &str, speed_path: &str, speed_bytes: u64) -> String {
    let mut sp = if speed_path.starts_with('/') {
        speed_path.to_string()
    } else {
        format!("/{speed_path}")
    };
    if !sp.contains("bytes=") {
        let sep = if sp.contains('?') { '&' } else { '?' };
        sp.push_str(&format!("{sep}bytes={speed_bytes}"));
    }
    format!("{origin}{sp}")
}

pub async fn probe_edge_candidates(
    base_url: &str,
    candidates: Vec<String>,
    probe_path: &str,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
) -> Result<Vec<EdgeProbeResult>> {
    probe_edge_candidates_with_speed(
        base_url,
        candidates,
        probe_path,
        timeout,
        ca_file,
        allow_http,
        None,
        None,
        0,
        0,
        timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn probe_edge_candidates_with_speed(
    base_url: &str,
    candidates: Vec<String>,
    probe_path: &str,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
    speed_path: Option<&str>,
    speed_headers: Option<&HashMap<String, String>>,
    speed_bytes: u64,
    speed_top_k: usize,
    speed_timeout: u64,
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
                        throughput_mibps: None,
                        speed_bytes: None,
                        speed_ms: None,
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
                        throughput_mibps: None,
                        speed_bytes: None,
                        speed_ms: None,
                    }
                }
                Err(e) => EdgeProbeResult {
                    ip,
                    ok: false,
                    status: 0,
                    latency_ms: None,
                    error: e.to_string(),
                    throughput_mibps: None,
                    speed_bytes: None,
                    speed_ms: None,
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

    if let Some(sp) = speed_path {
        if !sp.is_empty() && speed_bytes > 0 && speed_top_k > 0 {
            let speed_url = build_speed_url(&origin, sp, speed_bytes);
            let min_accept = (speed_bytes / 2).max(1);
            let mut tested = 0usize;
            for item in &mut results {
                if !item.ok || tested >= speed_top_k {
                    continue;
                }
                tested += 1;
                let Ok(speed_client) = HttpClient::new(
                    Some(&item.ip),
                    speed_timeout.max(1),
                    0,
                    0,
                    ca_file,
                    allow_http,
                    true,
                ) else {
                    continue;
                };
                let started = Instant::now();
                let resp = match speed_client
                    .request(
                        &speed_url,
                        Method::GET,
                        None,
                        None,
                        speed_headers,
                        None,
                        speed_bytes + 65536,
                        false,
                    )
                    .await
                {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                if matches!(resp.status, 404 | 405 | 501) {
                    // Older Worker without /probe: gracefully fall back to RTT ranking.
                    break;
                }
                if resp.status == 200 || resp.status == 206 {
                    let received = resp.data.as_ref().map(|d| d.len() as u64).unwrap_or(0);
                    if received >= min_accept {
                        let elapsed = started.elapsed().as_secs_f64().max(0.001);
                        let mibps = (((received as f64) / 1_048_576.0) / elapsed * 1000.0).round()
                            / 1000.0;
                        let speed_ms = (elapsed * 1000.0 * 10.0).round() / 10.0;
                        item.throughput_mibps = Some(mibps);
                        item.speed_bytes = Some(received);
                        item.speed_ms = Some(speed_ms);
                    }
                }
            }
        }
    }

    results.sort_by(|a, b| {
        b.ok.cmp(&a.ok)
            .then_with(|| {
                b.throughput_mibps
                    .is_some()
                    .cmp(&a.throughput_mibps.is_some())
            })
            .then_with(|| {
                b.throughput_mibps
                    .unwrap_or(0.0)
                    .total_cmp(&a.throughput_mibps.unwrap_or(0.0))
            })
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
    select_best_edge_ip_with_speed(
        base_url,
        candidates,
        candidates_file,
        probe_path,
        timeout,
        ca_file,
        allow_http,
        None,
        None,
        0,
        0,
        timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn select_best_edge_ip_with_speed(
    base_url: &str,
    candidates: &[String],
    candidates_file: Option<&Path>,
    probe_path: &str,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
    speed_path: Option<&str>,
    speed_headers: Option<&HashMap<String, String>>,
    speed_bytes: u64,
    speed_top_k: usize,
    speed_timeout: u64,
) -> Result<(String, Vec<EdgeProbeResult>)> {
    let ips = load_edge_candidates(candidates, candidates_file)?;
    let ranked = probe_edge_candidates_with_speed(
        base_url,
        ips,
        probe_path,
        timeout,
        ca_file,
        allow_http,
        speed_path,
        speed_headers,
        speed_bytes,
        speed_top_k,
        speed_timeout,
    )
    .await?;
    if let Some(best) = ranked.iter().find(|r| r.ok) {
        return Ok((best.ip.clone(), ranked));
    }
    Err(DrillError::Download(
        "所有候选边缘 IP 均不可达；请检查网络或通过 --edge-candidates-file 提供可用 IP".to_string(),
    ))
}
