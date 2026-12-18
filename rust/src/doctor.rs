use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use reqwest::Method;
use serde_json::{json, Value};
use url::Url;

use crate::client::{probe_http_range, HttpClient};
use crate::edge::{
    load_edge_candidates, probe_edge_candidates, probe_edge_candidates_with_speed, EdgeProbeResult,
};
use crate::error::Result;
use crate::source::validate_base_origin;

pub const DEFAULT_DOCTOR_TARGET: &str = "https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif";

fn command_exists(name: &str) -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return true;
        }
        #[cfg(windows)]
        {
            for ext in ["exe", "cmd", "bat"] {
                if dir.join(format!("{name}.{ext}")).is_file() {
                    return true;
                }
            }
        }
    }
    false
}

async fn probe_single_origin(
    url: &str,
    path: &str,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
    resolve_ip: Option<&str>,
    headers: Option<&HashMap<String, String>>,
    probe_mode: bool,
    max_bytes: u64,
) -> Result<(Value, Option<Vec<u8>>)> {
    let origin = validate_base_origin(url, allow_http, "doctor-url")?;
    let rel = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    let target_url = format!("{origin}{rel}");
    let client = HttpClient::new(resolve_ip, timeout.max(1), 0, 0, ca_file, allow_http, true)?;
    let started = Instant::now();
    match client
        .request(
            &target_url,
            Method::GET,
            None,
            None,
            headers,
            None,
            max_bytes,
            probe_mode,
        )
        .await
    {
        Ok(resp) => {
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
            let ok = (200..400).contains(&resp.status);
            Ok((
                json!({
                    "ok": ok,
                    "status": resp.status,
                    "latency_ms": if ok { Some(ms) } else { None::<f64> },
                    "error": if ok { String::new() } else { format!("status={}", resp.status) },
                }),
                resp.data,
            ))
        }
        Err(e) => Ok((
            json!({
                "ok": false,
                "status": 0,
                "latency_ms": null,
                "error": e.to_string(),
            }),
            None,
        )),
    }
}

async fn fetch_health_metadata(
    origin: &str,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
    resolve_ip: Option<&str>,
) -> Result<(Value, Option<bool>, Option<String>)> {
    let (status_info, data) = probe_single_origin(
        origin,
        "/health",
        timeout,
        ca_file,
        allow_http,
        resolve_ip,
        None,
        false,
        64 * 1024,
    )
    .await?;
    let mut r2_enabled = None;
    let mut probe_endpoint = None;
    if status_info.get("ok").and_then(|v| v.as_bool()) == Some(true) {
        if let Some(bytes) = data {
            if let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) {
                r2_enabled = parsed.get("r2_enabled").and_then(|v| v.as_bool());
                probe_endpoint = parsed
                    .get("probe_endpoint")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
            }
        }
    }
    Ok((status_info, r2_enabled, probe_endpoint))
}

async fn check_worker_auth(
    origin: &str,
    cf_token: &str,
    resolve_ip: Option<&str>,
    timeout: u64,
    ca_file: Option<&Path>,
    allow_http: bool,
) -> (bool, String, String) {
    let Ok(client) = HttpClient::new(resolve_ip, timeout.max(1), 0, 0, ca_file, allow_http, true)
    else {
        return (false, String::new(), "初始化 HTTP 客户端失败".to_string());
    };
    let mut headers = HashMap::new();
    headers.insert("Authorization".to_string(), format!("Bearer {cf_token}"));

    match client
        .request(
            &format!("{origin}/probe?bytes=65536"),
            Method::GET,
            None,
            None,
            Some(&headers),
            None,
            128 * 1024,
            false,
        )
        .await
    {
        Ok(resp) if resp.status == 200 => (true, "/probe".to_string(), String::new()),
        Ok(resp) if resp.status == 401 => (
            false,
            "/probe".to_string(),
            "HTTP 401 unauthorized (TRANSIT_TOKEN 不匹配)".to_string(),
        ),
        Ok(resp) if matches!(resp.status, 404 | 405 | 501) => {
            match client
                .request(
                    &format!("{origin}/proxy"),
                    Method::GET,
                    None,
                    None,
                    Some(&headers),
                    None,
                    64 * 1024,
                    false,
                )
                .await
            {
                Ok(pr) if pr.status == 200 || pr.status == 400 => {
                    (true, "/proxy".to_string(), String::new())
                }
                Ok(pr) if pr.status == 401 => (
                    false,
                    "/proxy".to_string(),
                    "HTTP 401 unauthorized (TRANSIT_TOKEN 不匹配)".to_string(),
                ),
                Ok(pr) => (false, "/proxy".to_string(), format!("status={}", pr.status)),
                Err(e) => (false, "/proxy".to_string(), e.to_string()),
            }
        }
        Ok(resp) => (false, "/probe".to_string(), format!("status={}", resp.status)),
        Err(e) => (false, "/probe".to_string(), e.to_string()),
    }
}

fn suggest_filename(target: &str) -> String {
    if let Ok(u) = Url::parse(target) {
        let seg = u
            .path()
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or("");
        if !seg.is_empty() {
            return seg.to_string();
        }
    }
    "download.bin".to_string()
}

pub struct DoctorOptions<'a> {
    pub worker_url: Option<&'a str>,
    pub cf_token: Option<&'a str>,
    pub cf_token_env: &'a str,
    pub openlist_url: Option<&'a str>,
    pub target: &'a str,
    pub skip_direct: bool,
    pub candidates: &'a [String],
    pub candidates_file: Option<&'a Path>,
    pub speed_bytes: u64,
    pub speed_top_k: usize,
    pub timeout: u64,
    pub ca_file: Option<&'a Path>,
    pub allow_http: bool,
}

pub async fn run_doctor(opts: DoctorOptions<'_>) -> Result<(Value, i32)> {
    let env_info = json!({
        "engine": "rust",
        "version": env!("CARGO_PKG_VERSION"),
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "has_rclone": command_exists("rclone"),
        "has_wrangler": command_exists("wrangler"),
    });

    // 1. Direct check
    let direct_info = if opts.skip_direct {
        json!({ "skipped": true, "ok": null })
    } else {
        let client = HttpClient::new(
            None,
            opts.timeout.max(1),
            0,
            0,
            opts.ca_file,
            opts.allow_http,
            true,
        )?;
        let started = Instant::now();
        match probe_http_range(&client, opts.target, None).await {
            Ok((size, ranged)) => {
                let ms = (started.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
                json!({
                    "skipped": false,
                    "target": opts.target,
                    "ok": true,
                    "latency_ms": ms,
                    "size": size,
                    "ranged": ranged,
                    "error": "",
                })
            }
            Err(e) => json!({
                "skipped": false,
                "target": opts.target,
                "ok": false,
                "latency_ms": null,
                "size": null,
                "ranged": null,
                "error": e.to_string(),
            }),
        }
    };

    let candidate_ips = load_edge_candidates(opts.candidates, opts.candidates_file)?;

    // 2. Worker check
    let mut worker_reachable = false;
    let mut worker_url_origin = String::new();
    let mut worker_rec_ip: Option<String> = None;
    let mut worker_r2_enabled: Option<bool> = None;
    let mut worker_probe_endpoint: Option<String> = None;
    let mut worker_token_provided = false;
    let mut worker_auth_ok: Option<bool> = None;
    let mut worker_auth_error = String::new();

    let worker_info = if let Some(raw_wurl) = opts.worker_url {
        let origin = validate_base_origin(raw_wurl, opts.allow_http, "worker-url")?;
        worker_url_origin = origin.clone();
        let (default_dns, mut r2_enabled, mut probe_endpoint) = fetch_health_metadata(
            &origin,
            opts.timeout,
            opts.ca_file,
            opts.allow_http,
            None,
        )
        .await?;

        let mut speed_hdrs = HashMap::new();
        let has_tok = opts.cf_token.is_some();
        worker_token_provided = has_tok;
        if let Some(tok) = opts.cf_token {
            speed_hdrs.insert("Authorization".to_string(), format!("Bearer {tok}"));
        }
        let ranked: Vec<EdgeProbeResult> = probe_edge_candidates_with_speed(
            &origin,
            candidate_ips.clone(),
            "/health",
            opts.timeout,
            opts.ca_file,
            opts.allow_http,
            if has_tok && opts.speed_bytes > 0 {
                Some("/probe")
            } else {
                None
            },
            if has_tok { Some(&speed_hdrs) } else { None },
            opts.speed_bytes,
            opts.speed_top_k,
            opts.timeout.max(6),
        )
        .await?;

        let best = ranked.iter().find(|r| r.ok);
        let rec_ip = best.map(|r| r.ip.clone());
        let sel_mode = if best.and_then(|r| r.throughput_mibps).is_some() {
            "throughput"
        } else {
            "latency"
        };

        if let Some(ip) = rec_ip.as_deref() {
            if r2_enabled.is_none() || probe_endpoint.is_none() {
                if let Ok((_, r2_e, pe_e)) = fetch_health_metadata(
                    &origin,
                    opts.timeout,
                    opts.ca_file,
                    opts.allow_http,
                    Some(ip),
                )
                .await
                {
                    if r2_enabled.is_none() {
                        r2_enabled = r2_e;
                    }
                    if probe_endpoint.is_none() {
                        probe_endpoint = pe_e;
                    }
                }
            }
        }

        let dns_ok = default_dns.get("ok").and_then(|v| v.as_bool()) == Some(true);
        worker_reachable = dns_ok || rec_ip.is_some();
        worker_rec_ip = rec_ip.clone();
        worker_r2_enabled = r2_enabled;
        worker_probe_endpoint = probe_endpoint.clone();

        let mut auth_method_out: Option<String> = None;
        if let Some(tok) = opts.cf_token {
            if worker_reachable {
                let (ok, method, err) = check_worker_auth(
                    &origin,
                    tok,
                    rec_ip.as_deref(),
                    opts.timeout,
                    opts.ca_file,
                    opts.allow_http,
                )
                .await;
                worker_auth_ok = Some(ok);
                if !method.is_empty() {
                    auth_method_out = Some(method);
                }
                worker_auth_error = err;
            }
        }

        json!({
            "configured": true,
            "url": origin,
            "default_dns": default_dns,
            "recommended_ip": rec_ip,
            "selection_mode": if rec_ip.is_some() { Some(sel_mode) } else { None },
            "r2_enabled": r2_enabled,
            "probe_endpoint": probe_endpoint,
            "token_provided": has_tok,
            "auth_ok": worker_auth_ok,
            "auth_method": auth_method_out,
            "auth_error": worker_auth_error,
            "edge_results": ranked,
        })
    } else {
        json!({ "configured": false })
    };

    // 3. OpenList check
    let mut openlist_reachable = false;
    let mut openlist_origin = String::new();
    let mut openlist_dns_ok = false;
    let mut openlist_rec_ip: Option<String> = None;
    let openlist_info = if let Some(raw_ol) = opts.openlist_url {
        let ol_origin = validate_base_origin(raw_ol, opts.allow_http, "openlist-base-url")?;
        openlist_origin = ol_origin.clone();
        let (ol_default, _) = probe_single_origin(
            &ol_origin,
            "/",
            opts.timeout,
            opts.ca_file,
            opts.allow_http,
            None,
            None,
            true,
            64 * 1024,
        )
        .await?;
        let ol_ranked = probe_edge_candidates(
            &ol_origin,
            candidate_ips,
            "/",
            opts.timeout,
            opts.ca_file,
            opts.allow_http,
        )
        .await?;
        let ol_best = ol_ranked.iter().find(|r| r.ok).map(|r| r.ip.clone());
        let dns_ok = ol_default.get("ok").and_then(|v| v.as_bool()) == Some(true);
        openlist_dns_ok = dns_ok;
        openlist_rec_ip = ol_best.clone();
        openlist_reachable = dns_ok || ol_best.is_some();
        json!({
            "configured": true,
            "url": ol_origin,
            "default_dns": ol_default,
            "recommended_ip": ol_best,
            "reachable": openlist_reachable,
        })
    } else {
        json!({ "configured": false })
    };

    // 4. Recommendation & exit code
    let filename = suggest_filename(opts.target);
    let direct_ok = direct_info.get("ok").and_then(|v| v.as_bool()) == Some(true);
    let auth_failed = worker_auth_ok == Some(false);

    let mut notes: Vec<String> = Vec::new();
    let (recommendation, exit_code) = if worker_reachable && worker_auth_ok == Some(true) {
        let ip_flag = if worker_rec_ip.is_some() {
            "--edge-race "
        } else {
            ""
        };
        let cmd = format!(
            "drill pull --relay cf-proxy --worker-url {worker_url_origin} --cf-token-env {} {ip_flag}--target '{}' --output ./downloads/{filename}",
            opts.cf_token_env, opts.target
        );
        if let Some(ip) = &worker_rec_ip {
            notes.push(format!("当前优选 CF 入口 IP: {ip}（也可显式传 --resolve-ip {ip}）"));
        }
        if worker_r2_enabled == Some(true) {
            notes.push(
                "Worker 已绑定 R2，如需分块缓冲可将 --relay 改为 cf-r2（默认 cf-proxy 零 R2 更快）"
                    .to_string(),
            );
        }
        if worker_probe_endpoint.is_none() {
            notes.push(
                "Worker 暂未检测到 /probe 端点，当前已自动回退 RTT 优选；升级 relays/cf-worker 可开启 1 MiB 微测速"
                    .to_string(),
            );
        }
        (
            json!({
                "relay": "cf-proxy",
                "summary": "Cloudflare Worker 通道可达且令牌鉴权通过，推荐默认免 R2 的 cf-proxy 路线",
                "command": cmd,
                "notes": notes,
            }),
            0,
        )
    } else if worker_reachable && auth_failed {
        notes.push(format!("Worker 鉴权失败：{worker_auth_error}"));
        notes.push(format!(
            "请核对 {} / --cf-token-file 是否与 npx wrangler secret put TRANSIT_TOKEN 一致",
            opts.cf_token_env
        ));
        (
            json!({
                "relay": "cf-proxy",
                "summary": "Worker 网络可达但 TRANSIT_TOKEN 鉴权失败（HTTP 401），请修正令牌后重试",
                "command": format!(
                    "drill pull --relay cf-proxy --worker-url {worker_url_origin} --cf-token-file ~/.config/drill-bit/transit.token --edge-race --target '{}' --output ./downloads/{filename}",
                    opts.target
                ),
                "notes": notes,
            }),
            1,
        )
    } else if worker_reachable && !worker_token_provided {
        notes.push(format!(
            "未提供 CF Worker 令牌（可通过环境变量 {} 或 --cf-token-file 传入）",
            opts.cf_token_env
        ));
        if openlist_reachable {
            notes.push("同时检测到 OpenList 可达，也可走 openlist 路线".to_string());
        } else if direct_ok {
            notes.push("同时检测到源站直连可达，可临时先用 --relay direct".to_string());
        }
        (
            json!({
                "relay": "cf-proxy",
                "summary": format!("Worker 网络可达，补全 {} 或 --cf-token-file 后即可启用 cf-proxy", opts.cf_token_env),
                "command": format!(
                    "drill pull --relay cf-proxy --worker-url {worker_url_origin} --cf-token-env {} --edge-race --target '{}' --output ./downloads/{filename}",
                    opts.cf_token_env, opts.target
                ),
                "notes": notes,
            }),
            if openlist_reachable || direct_ok { 0 } else { 1 },
        )
    } else if openlist_reachable {
        let ip_flag = if !openlist_dns_ok {
            if let Some(ip) = &openlist_rec_ip {
                format!("--resolve-ip {ip} ")
            } else {
                "--edge-race ".to_string()
            }
        } else {
            "--edge-race ".to_string()
        };
        if let Some(ip) = &openlist_rec_ip {
            notes.push(format!("OpenList 推荐入口 IP: {ip}"));
        }
        (
            json!({
                "relay": "openlist",
                "summary": "OpenList 实例可达，推荐通过 drill list + drill pull --relay openlist 分块回拉",
                "command": format!(
                    "drill list --base-url {openlist_origin} --password-file ~/.config/drill-bit/openlist.pass {ip_flag}--path '/'"
                ),
                "notes": notes,
            }),
            0,
        )
    } else if direct_ok {
        notes.push(
            "当前网络可直接访问源站并已开启断点续传与低速熔断；若后续跨洋断流可接入免费 cf-proxy"
                .to_string(),
        );
        (
            json!({
                "relay": "direct",
                "summary": "源站直连探测正常，可直接用 --relay direct 起步",
                "command": format!(
                    "drill pull --relay direct --target '{}' --output ./downloads/{filename}",
                    opts.target
                ),
                "notes": notes,
            }),
            0,
        )
    } else {
        notes.push(
            "零绑卡方案：参考 relays/cf-worker/README.md 用 1 个免费 CF 账号 + 可托管域名 5 分钟部署 cf-proxy"
                .to_string(),
        );
        notes.push("已有 Google Colab + 网盘方案：运行 drill stage 生成 Colab 异步转存任务包".to_string());
        (
            json!({
                "relay": "colab-rclone",
                "summary": "未检测到可用直连或中转通道，建议按需部署免 R2 的 cf-proxy 或改用 Colab + rclone 两阶段路线",
                "command": format!(
                    "drill stage --target '{}' --rclone-remote onedrive:remote-sensing-staging --out-dir ./stage-bundle",
                    opts.target
                ),
                "notes": notes,
            }),
            1,
        )
    };

    let report = json!({
        "environment": env_info,
        "direct": direct_info,
        "worker": worker_info,
        "openlist": openlist_info,
        "recommendation": recommendation,
    });
    Ok((report, exit_code))
}

pub fn format_doctor_report(report: &Value) -> String {
    let env = &report["environment"];
    let direct = &report["direct"];
    let worker = &report["worker"];
    let openlist = &report["openlist"];
    let rec = &report["recommendation"];

    let mut lines = vec![
        "=== drill-bit 环境与路由体检 (drill doctor) ===".to_string(),
        format!(
            "[环境] engine={} version={} os={}/{} rclone={} wrangler={}",
            env["engine"].as_str().unwrap_or("-"),
            env["version"].as_str().unwrap_or("-"),
            env["os"].as_str().unwrap_or("-"),
            env["arch"].as_str().unwrap_or("-"),
            if env["has_rclone"].as_bool() == Some(true) {
                "yes"
            } else {
                "no"
            },
            if env["has_wrangler"].as_bool() == Some(true) {
                "yes"
            } else {
                "no"
            },
        ),
    ];

    if direct["skipped"].as_bool() == Some(true) {
        lines.push("[直连] 已跳过 (--skip-direct)".to_string());
    } else if direct["ok"].as_bool() == Some(true) {
        lines.push(format!(
            "[直连] 可达 ({} ms, size={}, ranged={})",
            direct["latency_ms"], direct["size"], direct["ranged"]
        ));
    } else {
        lines.push(format!(
            "[直连] 不可达/受限: {}",
            direct["error"].as_str().unwrap_or("-")
        ));
    }

    if worker["configured"].as_bool() != Some(true) {
        lines.push("[Worker] 未配置（可传 --worker-url 或设置 DRILL_CF_WORKER_URL）".to_string());
    } else {
        let dns_ok = worker["default_dns"]["ok"].as_bool() == Some(true);
        let auth_state = if worker["token_provided"].as_bool() != Some(true) {
            "未提供令牌".to_string()
        } else if worker["auth_ok"].as_bool() == Some(true) {
            "鉴权通过".to_string()
        } else {
            format!(
                "鉴权失败: {}",
                worker["auth_error"].as_str().unwrap_or("-")
            )
        };
        lines.push(format!(
            "[Worker] {} | 默认DNS={} | 优选IP={} ({}) | R2={} | 令牌={}",
            worker["url"].as_str().unwrap_or("-"),
            if dns_ok { "通" } else { "不通" },
            worker["recommended_ip"].as_str().unwrap_or("无"),
            worker["selection_mode"].as_str().unwrap_or("-"),
            worker["r2_enabled"],
            auth_state
        ));
    }

    if openlist["configured"].as_bool() != Some(true) {
        lines.push("[OpenList] 未配置".to_string());
    } else {
        let dns_ok = openlist["default_dns"]["ok"].as_bool() == Some(true);
        lines.push(format!(
            "[OpenList] {} | 默认DNS={} | 优选IP={}",
            openlist["url"].as_str().unwrap_or("-"),
            if dns_ok { "通" } else { "不通" },
            openlist["recommended_ip"].as_str().unwrap_or("无")
        ));
    }

    lines.push(String::new());
    lines.push(format!(
        "[推荐路线] {} — {}",
        rec["relay"].as_str().unwrap_or("-"),
        rec["summary"].as_str().unwrap_or("-")
    ));
    lines.push(format!(
        "[参考命令] {}",
        rec["command"].as_str().unwrap_or("-")
    ));
    if let Some(arr) = rec["notes"].as_array() {
        for n in arr {
            if let Some(s) = n.as_str() {
                lines.push(format!("  - {s}"));
            }
        }
    }
    lines.join("\n")
}
