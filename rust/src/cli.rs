use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::client::{publish_file, sha256_file, HttpClient, PendingFile};
use crate::config::{
    default_config_path, expand_tilde, load_effective_config, read_secret, AppConfig,
    ChunkSizeSetting, DEFAULT_CONCURRENCY, DEFAULT_LOW_SPEED_LIMIT, DEFAULT_LOW_SPEED_TIME,
    DEFAULT_MAX_R2_INFLIGHT_GIB, DEFAULT_RETRIES, DEFAULT_TIMEOUT_SECONDS,
};
use crate::doctor::{format_doctor_report, run_doctor, DoctorOptions, DEFAULT_DOCTOR_TARGET};
use crate::edge::{
    load_edge_candidates, probe_edge_candidates_with_speed, select_best_edge_ip_with_speed,
};
use crate::error::{DrillError, Result};
use crate::relays::cf_proxy::CfProxyRelay;
use crate::relays::cf_r2::CfR2Relay;
use crate::relays::colab_rclone::{stage_bundle_with_options, ColabRcloneRelay};
use crate::relays::direct::DirectRelay;
use crate::relays::openlist::OpenListRelay;
use crate::relays::RelayKind;
use crate::setup::{config_output_path, run_setup, SetupOptions};
use crate::source::{
    build_upstream_headers, load_target_batch, output_name_key, validate_sha256, SourceTarget, TargetKind,
};

const CONFIG_EXAMPLE_JSON: &str = include_str!("../../config.example.json");

#[derive(Debug, Clone, ValueEnum)]
pub enum RelayChoice {
    #[value(name = "cf-r2")]
    CfR2,
    #[value(name = "cf-proxy")]
    CfProxy,
    #[value(name = "openlist")]
    OpenList,
    #[value(name = "colab-rclone")]
    ColabRclone,
    #[value(name = "direct")]
    Direct,
}

impl RelayChoice {
    fn as_str(&self) -> &'static str {
        match self {
            RelayChoice::CfR2 => "cf-r2",
            RelayChoice::CfProxy => "cf-proxy",
            RelayChoice::OpenList => "openlist",
            RelayChoice::ColabRclone => "colab-rclone",
            RelayChoice::Direct => "direct",
        }
    }
}

#[derive(Debug, Clone, ValueEnum)]
pub enum StorageChoice {
    Auto,
    Direct,
    Parts,
}

impl StorageChoice {
    fn as_str(&self) -> &'static str {
        match self {
            StorageChoice::Auto => "auto",
            StorageChoice::Direct => "direct",
            StorageChoice::Parts => "parts",
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "drill",
    version,
    about = "drill-bit: 模块化大规模科研与遥感数据跨网中转下载工具 (Rust)"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Args, Clone)]
pub struct CommonHttpArgs {
    #[arg(long)]
    pub config: Option<PathBuf>,
    #[arg(long, value_enum)]
    pub relay: Option<RelayChoice>,
    #[arg(long)]
    pub resolve_ip: Option<String>,
    #[arg(long)]
    pub edge_race: bool,
    #[arg(long)]
    pub no_edge_race: bool,
    #[arg(long)]
    pub edge_candidates_file: Option<PathBuf>,
    #[arg(long, default_value_t = 1024 * 1024)]
    pub edge_speed_bytes: u64,
    #[arg(long, default_value_t = 3)]
    pub edge_speed_top: usize,
    #[arg(long)]
    pub ca_file: Option<PathBuf>,
    #[arg(long, default_value_t = DEFAULT_TIMEOUT_SECONDS)]
    pub timeout: u64,
    #[arg(long)]
    pub low_speed_limit: Option<u64>,
    #[arg(long)]
    pub low_speed_time: Option<u64>,
    #[arg(long)]
    pub allow_http: bool,

    // CF Worker options
    #[arg(long)]
    pub worker_url: Option<String>,
    #[arg(long)]
    pub cf_token_file: Option<PathBuf>,
    #[arg(long)]
    pub cf_token_stdin: bool,
    #[arg(long, default_value = "DRILL_CF_TOKEN")]
    pub cf_token_env: String,
    #[arg(long)]
    pub max_inflight_gib: Option<f64>,

    // OpenList options
    #[arg(long)]
    pub base_url: Option<String>,
    #[arg(long)]
    pub username: Option<String>,
    #[arg(long)]
    pub password_file: Option<PathBuf>,
    #[arg(long)]
    pub token_file: Option<PathBuf>,
    #[arg(long)]
    pub password_stdin: bool,
    #[arg(long)]
    pub token_stdin: bool,
    #[arg(long)]
    pub path_password_file: Option<PathBuf>,

    // Colab / rclone options
    #[arg(long)]
    pub rclone_remote: Option<String>,
}

#[derive(Debug, Args, Clone)]
pub struct SourceArgs {
    /// 单个目标简写（等同 --target）
    #[arg(value_name = "TARGET")]
    pub target_pos: Option<String>,
    #[arg(long)]
    pub target: Option<String>,
    #[arg(long = "list")]
    pub list_file: Option<PathBuf>,
    #[arg(long)]
    pub upstream_bearer_file: Option<PathBuf>,
    #[arg(long)]
    pub upstream_bearer_env: Option<String>,
    #[arg(long)]
    pub upstream_cookie_file: Option<PathBuf>,
    #[arg(long = "upstream-header")]
    pub upstream_header: Vec<String>,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// 交互式或非交互式配置向导（写入 0600 凭据与 config.json）
    Setup {
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        non_interactive: bool,
        #[arg(long, value_enum)]
        relay: Option<RelayChoice>,
        #[arg(long)]
        worker_url: Option<String>,
        #[arg(long)]
        cf_token_file: Option<PathBuf>,
        #[arg(long)]
        cf_token_stdin: bool,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        username: Option<String>,
        #[arg(long)]
        password_file: Option<PathBuf>,
        #[arg(long)]
        password_stdin: bool,
        #[arg(long)]
        rclone_remote: Option<String>,
        #[arg(long, default_value_t = DEFAULT_CONCURRENCY)]
        concurrency: usize,
        #[arg(long)]
        edge_race: bool,
        #[arg(long)]
        no_edge_race: bool,
        #[arg(long)]
        skip_check: bool,
        #[arg(long)]
        allow_http: bool,
    },
    /// 探测数据源大小、HTTP Range 支持与中转状态
    Probe {
        #[command(flatten)]
        http: CommonHttpArgs,
        #[command(flatten)]
        source: SourceArgs,
    },
    /// 生成 Colab + rclone 异步转存任务包
    Stage {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        rclone_remote: Option<String>,
        #[arg(long)]
        openlist_prefix: Option<String>,
        #[arg(long, default_value = "./drill-stage-bundle")]
        out_dir: PathBuf,
        /// 允许更新现有任务包文件，始终保留输入清单
        #[arg(long)]
        force: bool,
        #[arg(long)]
        allow_http: bool,
        #[arg(long)]
        target: Option<String>,
        #[arg(long = "list")]
        list_file: Option<PathBuf>,
    },
    /// 通过选定中转模块断点并发下载到本地
    Pull {
        #[command(flatten)]
        http: CommonHttpArgs,
        #[command(flatten)]
        source: SourceArgs,
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long)]
        out_dir: Option<PathBuf>,
        /// 单文件预期字节数，与清单不一致时中止
        #[arg(long)]
        expected_size: Option<u64>,
        /// 单文件预期 SHA-256，校验通过才交付
        #[arg(long)]
        expected_sha256: Option<String>,
        /// 下载前检查所有目标都有预期 SHA-256，缺一即停止
        #[arg(long)]
        require_sha256: bool,
        #[arg(long)]
        chunk_mib: Option<ChunkSizeSetting>,
        #[arg(long, value_enum, default_value_t = StorageChoice::Auto)]
        storage_mode: StorageChoice,
        #[arg(long)]
        concurrency: Option<usize>,
        #[arg(long, default_value_t = 1)]
        file_concurrency: usize,
        #[arg(long)]
        retries: Option<usize>,
        #[arg(long)]
        skip_existing: bool,
        #[arg(long)]
        failed_manifest: Option<PathBuf>,
        #[arg(long)]
        continue_on_error: bool,
    },
    /// 查询 OpenList 文件/目录元数据（不下载）
    Inspect {
        #[command(flatten)]
        http: CommonHttpArgs,
        #[arg(long)]
        path: String,
    },
    /// 分页列出 OpenList 目录内容（不递归）
    List {
        #[command(flatten)]
        http: CommonHttpArgs,
        #[arg(long)]
        path: String,
        #[arg(long, default_value_t = 1)]
        page: u64,
        #[arg(long, default_value_t = 50)]
        per_page: u64,
    },
    /// 校验本地文件大小与 SHA-256
    Verify {
        #[arg(
            long,
            required_unless_present = "list_file",
            conflicts_with = "list_file"
        )]
        file: Option<PathBuf>,
        /// JSON 清单或保存的 pull JSON 报告
        #[arg(long = "list")]
        list_file: Option<PathBuf>,
        /// 本地数据目录
        #[arg(long)]
        out_dir: Option<PathBuf>,
        /// 缺少预期 SHA-256 的条目也判为失败
        #[arg(long)]
        require_sha256: bool,
        #[arg(long)]
        expected_size: Option<u64>,
        #[arg(long)]
        expected_sha256: Option<String>,
    },
    /// 初始化本地脱敏配置文件模板
    InitConfig {
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long)]
        force: bool,
    },
    /// 测速候选 Cloudflare 边缘 IP 并推荐最优 --resolve-ip
    EdgeCheck {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long, default_value = "/health")]
        probe_path: String,
        #[arg(long = "candidate")]
        candidate: Vec<String>,
        #[arg(long)]
        candidates_file: Option<PathBuf>,
        #[arg(long)]
        cf_token_file: Option<PathBuf>,
        #[arg(long)]
        cf_token_stdin: bool,
        #[arg(long, default_value = "DRILL_CF_TOKEN")]
        cf_token_env: String,
        #[arg(long, default_value = "/probe")]
        speed_path: String,
        #[arg(long, default_value_t = 1024 * 1024)]
        speed_bytes: u64,
        #[arg(long, default_value_t = 3)]
        speed_top: usize,
        #[arg(long, default_value_t = 5)]
        timeout: u64,
        #[arg(long)]
        ca_file: Option<PathBuf>,
        #[arg(long)]
        allow_http: bool,
    },
    /// 一键体检本地环境、直连可达性、Worker 鉴权与推荐路线
    Doctor {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        worker_url: Option<String>,
        #[arg(long)]
        cf_token_file: Option<PathBuf>,
        #[arg(long)]
        cf_token_stdin: bool,
        #[arg(long, default_value = "DRILL_CF_TOKEN")]
        cf_token_env: String,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long, default_value = DEFAULT_DOCTOR_TARGET)]
        target: String,
        #[arg(long)]
        skip_direct: bool,
        #[arg(long = "candidate")]
        candidate: Vec<String>,
        #[arg(long)]
        candidates_file: Option<PathBuf>,
        #[arg(long, default_value_t = 1024 * 1024)]
        speed_bytes: u64,
        #[arg(long, default_value_t = 3)]
        speed_top: usize,
        #[arg(long, default_value_t = 6)]
        timeout: u64,
        #[arg(long)]
        ca_file: Option<PathBuf>,
        #[arg(long)]
        allow_http: bool,
        #[arg(long)]
        json: bool,
    },
}

fn effective_relay_name(args: &CommonHttpArgs, cfg: &AppConfig) -> String {
    args.relay
        .as_ref()
        .map(|r| r.as_str().to_string())
        .or_else(|| cfg.default_relay.clone())
        .unwrap_or_else(|| "cf-proxy".to_string())
}

fn resolve_target_arg(source: &SourceArgs) -> Result<Option<&str>> {
    if source.target_pos.is_some() && (source.target.is_some() || source.list_file.is_some()) {
        return Err(DrillError::Source(
            "位置参数 <target> 不能与 --target 或 --list 同时使用".to_string(),
        ));
    }
    if source.target.is_some() && source.list_file.is_some() {
        return Err(DrillError::Source(
            "请二选一提供 --target 或 --list".to_string(),
        ));
    }
    Ok(source.target.as_deref().or(source.target_pos.as_deref()))
}

fn resolve_cf_token(
    args: &CommonHttpArgs,
    cfg: &AppConfig,
    relay_name: &str,
    required: bool,
) -> Result<Option<String>> {
    let rcfg = cfg.relays.get(relay_name).cloned().unwrap_or_default();
    let token_env = rcfg.token_env.unwrap_or_else(|| args.cf_token_env.clone());

    if args.cf_token_file.is_some() || args.cf_token_stdin {
        return read_secret(
            args.cf_token_file.as_deref(),
            args.cf_token_stdin,
            Some(&token_env),
            required,
            "CF Worker TRANSIT_TOKEN",
        );
    }
    if let Some(env_tok) = read_secret(
        None,
        false,
        Some(&token_env),
        false,
        "CF Worker TRANSIT_TOKEN",
    )? {
        return Ok(Some(env_tok));
    }
    if let Some(cfg_file) = &rcfg.token_file {
        return read_secret(
            Some(Path::new(cfg_file)),
            false,
            None,
            required,
            "CF Worker TRANSIT_TOKEN",
        );
    }
    if required {
        return Err(DrillError::Config(format!(
            "缺少CF Worker TRANSIT_TOKEN：请通过文件、stdin 或环境变量 {token_env} 提供"
        )));
    }
    Ok(None)
}

async fn make_http_clients(
    args: &CommonHttpArgs,
    cfg: &AppConfig,
    relay_name: &str,
    cf_token: Option<&str>,
) -> Result<(HttpClient, HttpClient)> {
    let rcfg = cfg.relays.get(relay_name).cloned().unwrap_or_default();
    let resolve_ip = args.resolve_ip.clone().or(rcfg.resolve_ip.clone());
    let mut edge_pool: Vec<String> = match resolve_ip {
        Some(ip) => vec![ip],
        None => Vec::new(),
    };

    let want_edge_race = edge_pool.is_empty()
        && !args.no_edge_race
        && (args.edge_race || cfg.edge_race.unwrap_or(false));
    if want_edge_race {
        let (race_url, probe_path) = match relay_name {
            "cf-proxy" | "cf-r2" => (
                args.worker_url
                    .clone()
                    .or_else(|| std::env::var("DRILL_CF_WORKER_URL").ok())
                    .or(rcfg.worker_url.clone()),
                "/health",
            ),
            "openlist" => (
                args.base_url
                    .clone()
                    .or_else(|| std::env::var("DRILL_OPENLIST_URL").ok())
                    .or(rcfg.base_url.clone()),
                "/",
            ),
            _ => (None, "/health"),
        };
        if let Some(url) = race_url {
            let use_speed = matches!(relay_name, "cf-proxy" | "cf-r2")
                && cf_token.is_some()
                && args.edge_speed_bytes > 0
                && args.edge_speed_top > 0;
            let mut speed_hdrs = HashMap::new();
            if let Some(tok) = cf_token {
                speed_hdrs.insert("Authorization".to_string(), format!("Bearer {tok}"));
            }
            let (best_ip, ranked) = select_best_edge_ip_with_speed(
                &url,
                &[],
                args.edge_candidates_file.as_deref(),
                probe_path,
                args.timeout.min(6),
                args.ca_file.as_deref(),
                args.allow_http,
                if use_speed { Some("/probe") } else { None },
                if use_speed { Some(&speed_hdrs) } else { None },
                if use_speed { args.edge_speed_bytes } else { 0 },
                if use_speed { args.edge_speed_top } else { 0 },
                6,
            )
            .await?;
            let pool_limit = args.edge_speed_top.max(1);
            edge_pool = ranked
                .iter()
                .filter(|r| r.ok)
                .take(pool_limit)
                .map(|r| r.ip.clone())
                .collect();
            let backup_note = if edge_pool.len() > 1 {
                format!("，备用 {:?}", &edge_pool[1..])
            } else {
                String::new()
            };
            let winner = ranked.iter().find(|r| r.ip == best_ip);
            match winner {
                Some(w) if w.throughput_mibps.is_some() => {
                    eprintln!(
                        "edge-race 选中入口 IP: {best_ip} (微测速 {:.2} MiB/s, RTT {} ms){backup_note}",
                        w.throughput_mibps.unwrap(),
                        w.latency_ms.unwrap_or(0.0)
                    );
                }
                Some(w) if w.latency_ms.is_some() => {
                    eprintln!(
                        "edge-race 选中入口 IP: {best_ip} (RTT {} ms){backup_note}",
                        w.latency_ms.unwrap()
                    );
                }
                _ => eprintln!("edge-race 选中入口 IP: {best_ip}{backup_note}"),
            }
        }
    }

    let low_speed_limit = args
        .low_speed_limit
        .or(cfg.low_speed_limit)
        .unwrap_or(DEFAULT_LOW_SPEED_LIMIT);
    let low_speed_time = args
        .low_speed_time
        .or(cfg.low_speed_time)
        .unwrap_or(DEFAULT_LOW_SPEED_TIME);

    let follow = HttpClient::new_with_edge_pool(
        &edge_pool,
        args.timeout,
        low_speed_limit,
        low_speed_time,
        args.ca_file.as_deref(),
        args.allow_http,
        true,
    )?;
    let no_redirect = HttpClient::new_with_edge_pool(
        &edge_pool,
        args.timeout,
        low_speed_limit,
        low_speed_time,
        args.ca_file.as_deref(),
        args.allow_http,
        false,
    )?;
    Ok((follow, no_redirect))
}

async fn build_relay(
    args: &CommonHttpArgs,
    cfg: &AppConfig,
    relay_name: &str,
    http_follow: HttpClient,
    http_no_redirect: HttpClient,
    cf_token: Option<&str>,
) -> Result<RelayKind> {
    let rcfg = cfg.relays.get(relay_name).cloned().unwrap_or_default();
    match relay_name {
        "direct" => Ok(RelayKind::Direct(DirectRelay { http: http_follow })),
        "cf-proxy" | "cf-r2" => {
            let worker_url = args
                .worker_url
                .clone()
                .or_else(|| std::env::var("DRILL_CF_WORKER_URL").ok())
                .or(rcfg.worker_url)
                .ok_or_else(|| {
                    DrillError::Config(format!(
                        "{relay_name} 需要 --worker-url 或环境变量 DRILL_CF_WORKER_URL"
                    ))
                })?;
            let token = match cf_token {
                Some(t) => t.to_string(),
                None => resolve_cf_token(args, cfg, relay_name, true)?.expect("required"),
            };
            if relay_name == "cf-proxy" {
                Ok(RelayKind::CfProxy(CfProxyRelay::new(
                    http_follow,
                    &worker_url,
                    &token,
                    args.allow_http,
                )?))
            } else {
                let max_gib = args
                    .max_inflight_gib
                    .or(cfg.max_r2_inflight_gib)
                    .unwrap_or(DEFAULT_MAX_R2_INFLIGHT_GIB);
                Ok(RelayKind::CfR2(CfR2Relay::new(
                    http_follow,
                    &worker_url,
                    &token,
                    max_gib,
                    args.allow_http,
                )?))
            }
        }
        "openlist" => {
            let base_url = args
                .base_url
                .clone()
                .or_else(|| std::env::var("DRILL_OPENLIST_URL").ok())
                .or(rcfg.base_url)
                .ok_or_else(|| {
                    DrillError::Config(
                        "openlist 需要 --base-url 或环境变量 DRILL_OPENLIST_URL".to_string(),
                    )
                })?;
            let username = args
                .username
                .clone()
                .or_else(|| std::env::var("DRILL_OPENLIST_USER").ok())
                .or(rcfg.username)
                .unwrap_or_else(|| "admin".to_string());
            let pass_file = args
                .password_file
                .clone()
                .or_else(|| {
                    std::env::var("DRILL_OPENLIST_PASS_FILE")
                        .ok()
                        .filter(|s| !s.is_empty())
                        .map(PathBuf::from)
                })
                .or_else(|| rcfg.password_file.map(PathBuf::from));
            let token = read_secret(
                args.token_file.as_deref(),
                args.token_stdin,
                None,
                false,
                "OpenList Token",
            )?;
            let password = if token.is_none() {
                read_secret(
                    pass_file.as_deref(),
                    args.password_stdin,
                    None,
                    true,
                    "OpenList 密码",
                )?
            } else {
                None
            };
            let path_password = read_secret(
                args.path_password_file.as_deref(),
                false,
                None,
                false,
                "OpenList 目录密码",
            )?
            .unwrap_or_default();

            let ol = OpenListRelay::connect(
                http_follow,
                http_no_redirect,
                &base_url,
                &username,
                password.as_deref(),
                token.as_deref(),
                &path_password,
                args.allow_http,
            )
            .await?;
            Ok(RelayKind::OpenList(ol))
        }
        "colab-rclone" => {
            let remote = args.rclone_remote.clone().or(rcfg.rclone_remote);
            Ok(RelayKind::ColabRclone(ColabRcloneRelay::new(
                remote.as_deref(),
            )?))
        }
        other => Err(DrillError::Config(format!("不支持的中转模块: {other}"))),
    }
}

async fn check_skip_existing(
    dest: &Path,
    target: &SourceTarget,
    relay: &RelayKind,
) -> Result<Option<Value>> {
    let meta = match std::fs::symlink_metadata(dest) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(DrillError::Download(format!(
            "目标路径为软链接，拒绝跳过或覆盖: {}",
            dest.display()
        )));
    }
    if !meta.is_file() {
        return Err(DrillError::Download(format!(
            "目标路径非普通文件: {}",
            dest.display()
        )));
    }
    let actual_size = meta.len();
    if let Some(exp) = target.expected_size {
        if actual_size != exp {
            return Err(DrillError::Download(format!(
                "已存在文件大小不符，拒绝跳过: {}（期望 {exp}，实际 {actual_size}）",
                dest.display()
            )));
        }
    }

    let mut actual_sha: Option<String> = None;
    let verified = if let Some(exp_sha) = &target.expected_sha256 {
        let path = dest.to_path_buf();
        let sha = tokio::task::spawn_blocking(move || sha256_file(&path))
            .await
            .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??;
        if !sha.eq_ignore_ascii_case(exp_sha) {
            return Err(DrillError::Download(format!(
                "已存在文件 SHA-256 校验失败，拒绝跳过: {}（期望 {exp_sha}，实际 {sha}）",
                dest.display()
            )));
        }
        actual_sha = Some(sha);
        "sha256"
    } else if target.expected_size.is_some() {
        "size"
    } else {
        let remote_size = relay.probe(target).await?.size;
        if remote_size != Some(actual_size) {
            return Err(DrillError::Download(format!(
                "无法确认已有文件与源大小一致，拒绝跳过: {}（源 {remote_size:?}，实际 {actual_size}）",
                dest.display()
            )));
        }
        "remote-size"
    };

    Ok(Some(json!({
        "output": dest.display().to_string(),
        "target": target.source,
        "bytes": actual_size,
        "sha256": actual_sha,
        "skipped": true,
        "verified": verified,
    })))
}

fn failure_to_manifest_item(target: &SourceTarget, error: &str) -> Value {
    let mut obj = serde_json::Map::new();
    if target.kind == TargetKind::Http {
        obj.insert("url".to_string(), json!(target.source));
    } else {
        obj.insert("staged_path".to_string(), json!(target.source));
    }
    if let Some(n) = &target.output_name {
        obj.insert("output_name".to_string(), json!(n));
    }
    if let Some(s) = target.expected_size {
        obj.insert("size".to_string(), json!(s));
    }
    if let Some(h) = &target.expected_sha256 {
        obj.insert("sha256".to_string(), json!(h));
    }
    obj.insert("error".to_string(), json!(error));
    Value::Object(obj)
}

fn utc_now_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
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

fn failure_path(
    dir: &Path,
    requested: Option<&Path>,
    planned: &HashSet<PathBuf>,
) -> Result<PathBuf> {
    if let Some(p) = requested {
        let path = std::env::current_dir()?.join(expand_tilde(p));
        let normalized = match (path.parent(), path.file_name()) {
            (Some(parent), Some(name)) => parent
                .canonicalize()
                .unwrap_or_else(|_| parent.to_path_buf())
                .join(output_name_key(&name.to_string_lossy())),
            _ => return Err(DrillError::Config("--failed-manifest 路径无效".to_string())),
        };
        if std::fs::symlink_metadata(&path).is_ok() || planned.contains(&normalized) {
            return Err(DrillError::Config(
                "--failed-manifest 与现有文件或下载目标冲突，请使用新路径".to_string(),
            ));
        }
        return Ok(path);
    }
    let mut path = dir.join("failed_manifest.json");
    let mut serial = 0u64;
    while planned.contains(&path) || std::fs::symlink_metadata(&path).is_ok() {
        serial += 1;
        path = dir.join(format!("failed_manifest.{serial}.json"));
    }
    Ok(path)
}

fn save_json_value_atomic(path: &Path, val: &Value) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = PendingFile::new(path, "failures")?;
    let text = serde_json::to_string_pretty(val)
        .map_err(|e| DrillError::Download(format!("JSON 序列化失败: {e}")))?;
    std::fs::write(&tmp.0, text)?;
    publish_file(&tmp.0, path)
}

enum BatchOutcome {
    Completed(usize, Value),
    Skipped(usize, Value),
    Failed(usize, Value, Value),
}

async fn next_outcome(tasks: &mut JoinSet<Result<BatchOutcome>>) -> Result<BatchOutcome> {
    let result = tasks
        .join_next()
        .await
        .expect("non-empty batch")
        .map_err(|e| DrillError::Download(format!("批处理任务异常终止: {e}")))
        .and_then(|r| r);
    if result.is_err() {
        // Do not drop in-flight files in the middle of a checkpoint write or R2 cleanup.
        while tasks.join_next().await.is_some() {}
    }
    result
}

// The executable has one command per process. Library callers of run() do not install signal handlers.
static INTERRUPTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub(crate) fn interrupted() -> bool {
    INTERRUPTED.load(std::sync::atomic::Ordering::Acquire)
}

pub(crate) fn check_interrupt() -> Result<()> {
    if interrupted() {
        return Err(DrillError::Download("已中断，保留断点".to_string()));
    }
    Ok(())
}

pub async fn run_interruptible(cli: Cli) -> Result<i32> {
    let pulling = matches!(&cli.command, Commands::Pull { .. });
    let command = run(cli);
    tokio::pin!(command);
    tokio::select! {
        result = &mut command => return result,
        signal = tokio::signal::ctrl_c() => signal?,
    }
    if pulling {
        INTERRUPTED.store(true, std::sync::atomic::Ordering::Release);
        eprintln!("收到中断，等待在途分块写入和清理。再次按 Ctrl+C 将立即退出。");
        tokio::select! {
            _ = &mut command => {}
            _ = tokio::signal::ctrl_c() => std::process::exit(130),
        }
        eprintln!("已中断，已完成分块保留在 .drill-parts，可重跑续传");
    }
    Ok(130)
}

pub async fn run(cli: Cli) -> Result<i32> {
    match cli.command {
        Commands::Setup {
            output,
            force,
            non_interactive,
            relay,
            worker_url,
            cf_token_file,
            cf_token_stdin,
            base_url,
            username,
            password_file,
            password_stdin,
            rclone_remote,
            concurrency,
            edge_race,
            no_edge_race,
            skip_check,
            allow_http,
        } => {
            let out_path = output.unwrap_or_else(default_config_path);
            let edge_race_opt = if edge_race {
                Some(true)
            } else if no_edge_race {
                Some(false)
            } else {
                None
            };
            let (result, code) = run_setup(SetupOptions {
                output: &out_path,
                force,
                non_interactive,
                relay: relay.as_ref().map(RelayChoice::as_str),
                worker_url: worker_url.as_deref(),
                cf_token_file: cf_token_file.as_deref(),
                cf_token_stdin,
                base_url: base_url.as_deref(),
                username: username.as_deref(),
                password_file: password_file.as_deref(),
                password_stdin,
                rclone_remote: rclone_remote.as_deref(),
                concurrency,
                edge_race: edge_race_opt,
                skip_check,
                allow_http,
            })
            .await?;
            if non_interactive {
                println!("{}", serde_json::to_string_pretty(&result).unwrap());
            }
            Ok(code)
        }
        Commands::Probe { http, source } => {
            let cfg = load_effective_config(http.config.as_deref())?;
            let relay_name = effective_relay_name(&http, &cfg);
            let cf_token = if matches!(relay_name.as_str(), "cf-proxy" | "cf-r2") {
                resolve_cf_token(&http, &cfg, &relay_name, true)?
            } else {
                None
            };
            let (http_follow, http_no_redir) =
                make_http_clients(&http, &cfg, &relay_name, cf_token.as_deref()).await?;
            let relay = build_relay(
                &http,
                &cfg,
                &relay_name,
                http_follow,
                http_no_redir,
                cf_token.as_deref(),
            )
            .await?;
            let headers = build_upstream_headers(
                source.upstream_bearer_file.as_deref(),
                source.upstream_bearer_env.as_deref(),
                source.upstream_cookie_file.as_deref(),
                &source.upstream_header,
            )?;
            let target_arg = resolve_target_arg(&source)?;
            let (targets, incomplete) = load_target_batch(
                target_arg,
                source.list_file.as_deref(),
                http.allow_http,
                &headers,
            )?;
            let mut results = Vec::with_capacity(targets.len());
            for item in &targets {
                results.push(relay.probe(item).await?);
            }
            let mut report = if results.len() == 1 {
                json!(results[0])
            } else {
                json!({ "items": results })
            };
            if incomplete > 0 {
                report["incomplete_count"] = json!(incomplete);
            }
            println!("{}", serde_json::to_string_pretty(&report).unwrap());
            Ok(if incomplete > 0 { 1 } else { 0 })
        }
        Commands::Stage {
            config,
            rclone_remote,
            openlist_prefix,
            out_dir,
            force,
            allow_http,
            target,
            list_file,
        } => {
            let cfg = load_effective_config(config.as_deref())?;
            let rcfg = cfg.relays.get("colab-rclone").cloned().unwrap_or_default();
            let remote = rclone_remote.or(rcfg.rclone_remote).ok_or_else(|| {
                DrillError::Config(
                    "stage 需要 --rclone-remote（例如 onedrive:remote-sensing-staging）"
                        .to_string(),
                )
            })?;
            let prefix = openlist_prefix.or(rcfg.openlist_prefix);
            let empty = std::collections::HashMap::new();
            let (targets, incomplete) =
                load_target_batch(target.as_deref(), list_file.as_deref(), allow_http, &empty)?;
            if incomplete > 0 {
                return Err(DrillError::Source(format!(
                    "清单仍有 {incomplete} 项未完成，请使用原始完整计划生成转存包"
                )));
            }
            let summary = stage_bundle_with_options(
                &targets,
                &out_dir,
                &remote,
                prefix.as_deref(),
                force,
                list_file.as_deref(),
            )?;
            println!("{}", serde_json::to_string_pretty(&summary).unwrap());
            Ok(0)
        }
        Commands::Pull {
            http,
            source,
            output,
            out_dir,
            expected_size,
            expected_sha256,
            require_sha256,
            chunk_mib,
            storage_mode,
            concurrency,
            file_concurrency,
            retries,
            skip_existing,
            failed_manifest,
            continue_on_error,
        } => {
            if !(1..=8).contains(&file_concurrency) {
                return Err(DrillError::Config(
                    "--file-concurrency 必须在 1..8 之间".to_string(),
                ));
            }
            let headers = build_upstream_headers(
                source.upstream_bearer_file.as_deref(),
                source.upstream_bearer_env.as_deref(),
                source.upstream_cookie_file.as_deref(),
                &source.upstream_header,
            )?;
            let (mut targets, incomplete) = load_target_batch(
                resolve_target_arg(&source)?,
                source.list_file.as_deref(),
                http.allow_http,
                &headers,
            )?;
            if incomplete > 0 {
                if !continue_on_error {
                    return Err(DrillError::Source(format!(
                        "上游转存仍有 {incomplete} 项未完成，如需仅拉取可用项，请传 --continue-on-error"
                    )));
                }
                eprintln!("上游转存仍有 {incomplete} 项未完成，仅拉取已确认项");
            }
            let finish = |mut report: Value| {
                check_interrupt()?;
                if incomplete > 0 {
                    report["incomplete_count"] = json!(incomplete);
                }
                let failed = report["failed"]
                    .as_array()
                    .is_some_and(|items| !items.is_empty());
                println!("{}", serde_json::to_string_pretty(&report).unwrap());
                Ok(i32::from(incomplete > 0 || failed))
            };
            if output.is_some() && (targets.len() != 1 || out_dir.is_some()) {
                return Err(DrillError::Config(
                    "--output 仅适用于单个目标，且不能与 --out-dir 同用".to_string(),
                ));
            }
            if expected_size.is_some() || expected_sha256.is_some() {
                if targets.len() != 1 {
                    return Err(DrillError::Config(
                        "--expected-size 和 --expected-sha256 仅适用于单个目标，批量请在清单中逐项填写".to_string(),
                    ));
                }
                let item = &mut targets[0];
                if let Some(size) = expected_size {
                    if item.expected_size.is_some_and(|s| s != size) {
                        return Err(DrillError::Config("--expected-size 与清单冲突".to_string()));
                    }
                    item.expected_size = Some(size);
                }
                if let Some(value) = expected_sha256 {
                    let digest = validate_sha256(&value)?;
                    if item.expected_sha256.as_ref().is_some_and(|h| h != &digest) {
                        return Err(DrillError::Config(
                            "--expected-sha256 与清单冲突".to_string(),
                        ));
                    }
                    item.expected_sha256 = Some(digest);
                }
            }
            if require_sha256 && targets.iter().any(|t| t.expected_sha256.is_none()) {
                return Err(DrillError::Config(
                    "--require-sha256 要求每个目标都有预期 SHA-256，尚未开始下载".to_string(),
                ));
            }
            let cfg = load_effective_config(http.config.as_deref())?;
            let relay_name = effective_relay_name(&http, &cfg);
            let cf_token = if matches!(relay_name.as_str(), "cf-proxy" | "cf-r2") {
                resolve_cf_token(&http, &cfg, &relay_name, true)?
            } else {
                None
            };
            let (http_follow, http_no_redir) =
                make_http_clients(&http, &cfg, &relay_name, cf_token.as_deref()).await?;
            let relay = Arc::new(
                build_relay(
                    &http,
                    &cfg,
                    &relay_name,
                    http_follow,
                    http_no_redir,
                    cf_token.as_deref(),
                )
                .await?,
            );
            let chunk_mib = chunk_mib
                .or(cfg.chunk_mib)
                .and_then(ChunkSizeSetting::as_option);
            let concurrency = concurrency
                .or(cfg.concurrency)
                .unwrap_or(DEFAULT_CONCURRENCY);
            if !(1..=16).contains(&concurrency) {
                return Err(DrillError::Config(
                    "concurrency 必须在 1..16 之间".to_string(),
                ));
            }
            let retries = retries.or(cfg.retries).unwrap_or(DEFAULT_RETRIES);
            if retries > 5 {
                return Err(DrillError::Config("--retries 必须在 0..5 之间".to_string()));
            }
            let file_concurrency = file_concurrency.min(concurrency);
            let storage_str = storage_mode.as_str().to_string();

            if targets.len() == 1 && out_dir.is_none() {
                let single_out = match output {
                    Some(p) => {
                        let exp = expand_tilde(&p);
                        if exp.is_absolute() {
                            exp
                        } else {
                            std::env::current_dir()?.join(exp)
                        }
                    }
                    None => {
                        let fname = targets[0]
                            .output_name
                            .clone()
                            .unwrap_or_else(|| "download.bin".to_string());
                        std::env::current_dir()?.join(fname)
                    }
                };
                if skip_existing {
                    if let Some(skip_rep) =
                        check_skip_existing(&single_out, &targets[0], &relay).await?
                    {
                        return finish(skip_rep);
                    }
                }
                let report = relay
                    .pull(
                        &targets[0],
                        &single_out,
                        chunk_mib,
                        concurrency,
                        retries,
                        &storage_str,
                        None,
                        "",
                    )
                    .await?;
                return finish(json!(report));
            }

            let out_dir = out_dir
                .ok_or_else(|| DrillError::Config("批量清单下载请提供 --out-dir".to_string()))?;
            let expanded_dir = {
                let e = expand_tilde(&out_dir);
                if e.is_absolute() {
                    e
                } else {
                    std::env::current_dir()?.join(e)
                }
            };
            std::fs::create_dir_all(&expanded_dir)?;
            let expanded_dir = expanded_dir.canonicalize()?;

            let mut planned: Vec<(usize, SourceTarget, PathBuf)> =
                Vec::with_capacity(targets.len());
            let mut seen_dests: HashSet<PathBuf> = HashSet::new();
            for (idx, item) in targets.into_iter().enumerate() {
                let name = item
                    .output_name
                    .clone()
                    .unwrap_or_else(|| format!("item_{:04}.bin", idx + 1));
                let dest = expanded_dir.join(&name);
                if !seen_dests.insert(expanded_dir.join(output_name_key(&name))) {
                    return Err(DrillError::Source(format!(
                        "批量清单存在重复输出文件名: {name}"
                    )));
                }
                planned.push((idx, item, dest));
            }

            let failure_output = if continue_on_error {
                Some(failure_path(
                    &expanded_dir,
                    failed_manifest.as_deref(),
                    &seen_dests,
                )?)
            } else {
                None
            };
            let global_sem = if file_concurrency > 1 {
                Some(Arc::new(Semaphore::new(concurrency)))
            } else {
                None
            };
            let per_file_streams = if file_concurrency > 1 && relay_name == "colab-rclone" {
                (concurrency / file_concurrency).max(1)
            } else {
                concurrency
            };
            let multi_prefix = file_concurrency > 1;

            let mut outcomes: Vec<BatchOutcome> = Vec::with_capacity(planned.len());
            if file_concurrency == 1 {
                for (idx, item, dest) in planned {
                    check_interrupt()?;
                    if skip_existing {
                        match check_skip_existing(&dest, &item, &relay).await {
                            Ok(Some(skip_rep)) => {
                                outcomes.push(BatchOutcome::Skipped(idx, skip_rep));
                                continue;
                            }
                            Ok(None) => {}
                            Err(e) if continue_on_error => {
                                let mi = failure_to_manifest_item(&item, &e.to_string());
                                outcomes.push(BatchOutcome::Failed(
                                    idx,
                                    json!({
                                        "target": item.source,
                                        "output": dest.display().to_string(),
                                        "error": e.to_string(),
                                    }),
                                    mi,
                                ));
                                continue;
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    match relay
                        .pull(
                            &item,
                            &dest,
                            chunk_mib,
                            per_file_streams,
                            retries,
                            &storage_str,
                            None,
                            "",
                        )
                        .await
                    {
                        Ok(r) => outcomes.push(BatchOutcome::Completed(
                            idx,
                            serde_json::to_value(r).unwrap(),
                        )),
                        Err(e) if continue_on_error => {
                            let mi = failure_to_manifest_item(&item, &e.to_string());
                            outcomes.push(BatchOutcome::Failed(
                                idx,
                                json!({
                                    "target": item.source,
                                    "output": dest.display().to_string(),
                                    "error": e.to_string(),
                                }),
                                mi,
                            ));
                        }
                        Err(e) => return Err(e),
                    }
                }
            } else {
                let mut set: JoinSet<Result<BatchOutcome>> = JoinSet::new();
                for (idx, item, dest) in planned {
                    if set.len() == file_concurrency {
                        outcomes.push(next_outcome(&mut set).await?);
                    }
                    if interrupted() {
                        break;
                    }
                    let relay = relay.clone();
                    let global_sem = global_sem.clone();
                    let storage_str = storage_str.clone();
                    set.spawn(async move {
                        check_interrupt()?;
                        if skip_existing {
                            match check_skip_existing(&dest, &item, &relay).await {
                                Ok(Some(skip_rep)) => {
                                    return Ok(BatchOutcome::Skipped(idx, skip_rep));
                                }
                                Ok(None) => {}
                                Err(e) if continue_on_error => {
                                    let mi = failure_to_manifest_item(&item, &e.to_string());
                                    return Ok(BatchOutcome::Failed(
                                        idx,
                                        json!({
                                            "target": item.source,
                                            "output": dest.display().to_string(),
                                            "error": e.to_string(),
                                        }),
                                        mi,
                                    ));
                                }
                                Err(e) => return Err(e),
                            }
                        }
                        let prefix = if multi_prefix {
                            format!(
                                "[{}] ",
                                dest.file_name().and_then(|s| s.to_str()).unwrap_or("file")
                            )
                        } else {
                            String::new()
                        };
                        match relay
                            .pull(
                                &item,
                                &dest,
                                chunk_mib,
                                per_file_streams,
                                retries,
                                &storage_str,
                                global_sem,
                                &prefix,
                            )
                            .await
                        {
                            Ok(r) => Ok(BatchOutcome::Completed(
                                idx,
                                serde_json::to_value(r).unwrap(),
                            )),
                            Err(e) if continue_on_error => {
                                let mi = failure_to_manifest_item(&item, &e.to_string());
                                Ok(BatchOutcome::Failed(
                                    idx,
                                    json!({
                                        "target": item.source,
                                        "output": dest.display().to_string(),
                                        "error": e.to_string(),
                                    }),
                                    mi,
                                ))
                            }
                            Err(e) => Err(e),
                        }
                    });
                }
                while !set.is_empty() {
                    outcomes.push(next_outcome(&mut set).await?);
                }
            }

            check_interrupt()?;
            outcomes.sort_by_key(|o| match o {
                BatchOutcome::Completed(i, _)
                | BatchOutcome::Skipped(i, _)
                | BatchOutcome::Failed(i, _, _) => *i,
            });

            let mut reports = Vec::new();
            let mut skipped = Vec::new();
            let mut failures = Vec::new();
            let mut failed_items = Vec::new();
            for o in outcomes {
                match o {
                    BatchOutcome::Completed(_, r) => reports.push(r),
                    BatchOutcome::Skipped(_, s) => skipped.push(s),
                    BatchOutcome::Failed(_, f, mi) => {
                        failures.push(f);
                        failed_items.push(mi);
                    }
                }
            }

            let mut summary = json!({
                "completed": reports,
                "skipped": skipped,
                "failed": failures,
            });
            if !failures.is_empty() {
                let fm_path = failure_output.expect("continued after error");
                save_json_value_atomic(
                    &fm_path,
                    &json!({
                        "version": 1,
                        "created_at": utc_now_iso(),
                        "items": failed_items,
                    }),
                )?;
                summary["failed_manifest"] = json!(fm_path.display().to_string());
            }
            finish(summary)
        }
        Commands::Inspect { mut http, path } => {
            let cfg = load_effective_config(http.config.as_deref())?;
            http.relay = Some(RelayChoice::OpenList);
            let (http_follow, http_no_redir) =
                make_http_clients(&http, &cfg, "openlist", None).await?;
            let relay =
                build_relay(&http, &cfg, "openlist", http_follow, http_no_redir, None).await?;
            let RelayKind::OpenList(ol) = relay else {
                unreachable!();
            };
            let data = ol.inspect(&path).await?;
            println!("{}", serde_json::to_string_pretty(&data).unwrap());
            Ok(0)
        }
        Commands::List {
            mut http,
            path,
            page,
            per_page,
        } => {
            let cfg = load_effective_config(http.config.as_deref())?;
            http.relay = Some(RelayChoice::OpenList);
            let (http_follow, http_no_redir) =
                make_http_clients(&http, &cfg, "openlist", None).await?;
            let relay =
                build_relay(&http, &cfg, "openlist", http_follow, http_no_redir, None).await?;
            let RelayKind::OpenList(ol) = relay else {
                unreachable!();
            };
            let data = ol.list_directory(&path, page, per_page).await?;
            println!("{}", serde_json::to_string_pretty(&data).unwrap());
            Ok(0)
        }
        Commands::Verify {
            file,
            list_file,
            out_dir,
            require_sha256,
            expected_size,
            expected_sha256,
        } => {
            if let Some(path) = list_file {
                if out_dir.is_none() || expected_size.is_some() || expected_sha256.is_some() {
                    return Err(DrillError::Config(
                        "verify --list 需要 --out-dir，预期大小和摘要请在清单中逐项填写"
                            .to_string(),
                    ));
                }
                let report =
                    crate::verify::verify_manifest(&path, &out_dir.unwrap(), require_sha256)?;
                println!("{}", serde_json::to_string_pretty(&report).unwrap());
                return Ok(if report["ok"] == true { 0 } else { 1 });
            }
            if out_dir.is_some() || require_sha256 {
                return Err(DrillError::Config(
                    "--out-dir 和 --require-sha256 仅适用于 verify --list".to_string(),
                ));
            }
            let expected_sha256 = expected_sha256
                .as_deref()
                .map(validate_sha256)
                .transpose()?;
            let file =
                file.ok_or_else(|| DrillError::Config("请提供 --file 或 --list".to_string()))?;
            let resolved = std::env::current_dir()?.join(expand_tilde(&file));
            if !std::fs::symlink_metadata(&resolved).is_ok_and(|meta| meta.is_file()) {
                return Err(DrillError::Download(format!(
                    "待校验路径不是普通文件: {}",
                    resolved.display()
                )));
            }
            let actual_size = std::fs::metadata(&resolved)?.len();
            let actual_sha = sha256_file(&resolved)?;
            let mut ok = true;
            if let Some(s) = expected_size {
                if actual_size != s {
                    ok = false;
                }
            }
            if let Some(h) = &expected_sha256 {
                if !actual_sha.eq_ignore_ascii_case(h) {
                    ok = false;
                }
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "file": resolved.display().to_string(),
                    "size": actual_size,
                    "sha256": actual_sha,
                    "ok": ok,
                }))
                .unwrap()
            );
            Ok(if ok { 0 } else { 1 })
        }
        Commands::InitConfig { output, force } => {
            let dest = output.unwrap_or_else(default_config_path);
            let expanded = config_output_path(&dest, force, &[])?;
            crate::manifest::write_private_text(&expanded, CONFIG_EXAMPLE_JSON, force)?;
            println!("已生成配置文件模板: {}", expanded.display());
            Ok(0)
        }
        Commands::EdgeCheck {
            config,
            base_url,
            probe_path,
            candidate,
            candidates_file,
            cf_token_file,
            cf_token_stdin,
            cf_token_env,
            speed_path,
            speed_bytes,
            speed_top,
            timeout,
            ca_file,
            allow_http,
        } => {
            let cfg = load_effective_config(config.as_deref())?;
            let rcfg = cfg.relays.get("cf-proxy").cloned().unwrap_or_default();
            let url = base_url
                .or_else(|| std::env::var("DRILL_CF_WORKER_URL").ok())
                .or(rcfg.worker_url)
                .ok_or_else(|| {
                    DrillError::Config(
                        "edge-check 需要 --base-url 或环境变量 DRILL_CF_WORKER_URL".to_string(),
                    )
                })?;
            let token_env = rcfg.token_env.unwrap_or(cf_token_env);
            let cf_token = if cf_token_file.is_some() || cf_token_stdin {
                read_secret(
                    cf_token_file.as_deref(),
                    cf_token_stdin,
                    Some(&token_env),
                    false,
                    "CF Worker TRANSIT_TOKEN",
                )?
            } else {
                match read_secret(
                    None,
                    false,
                    Some(&token_env),
                    false,
                    "CF Worker TRANSIT_TOKEN",
                )? {
                    Some(t) => Some(t),
                    None => match &rcfg.token_file {
                        Some(tf) => read_secret(
                            Some(Path::new(tf)),
                            false,
                            None,
                            false,
                            "CF Worker TRANSIT_TOKEN",
                        )?,
                        None => None,
                    },
                }
            };
            let ips = load_edge_candidates(&candidate, candidates_file.as_deref())?;
            let use_speed = cf_token.is_some() && speed_bytes > 0 && speed_top > 0;
            let mut speed_hdrs = HashMap::new();
            if let Some(tok) = &cf_token {
                speed_hdrs.insert("Authorization".to_string(), format!("Bearer {tok}"));
            }
            let ranked = probe_edge_candidates_with_speed(
                &url,
                ips,
                &probe_path,
                timeout,
                ca_file.as_deref(),
                allow_http,
                if use_speed {
                    Some(speed_path.as_str())
                } else {
                    None
                },
                if use_speed { Some(&speed_hdrs) } else { None },
                if use_speed { speed_bytes } else { 0 },
                if use_speed { speed_top } else { 0 },
                timeout.max(6),
            )
            .await?;
            let best_item = ranked.iter().find(|r| r.ok);
            let best = best_item.map(|r| r.ip.clone());
            let selection_mode = if best_item.and_then(|r| r.throughput_mibps).is_some() {
                "throughput"
            } else {
                "latency"
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "base_url": url,
                    "probe_path": probe_path,
                    "selection_mode": selection_mode,
                    "recommended_ip": best,
                    "results": ranked,
                }))
                .unwrap()
            );
            Ok(if best.is_some() { 0 } else { 1 })
        }
        Commands::Doctor {
            config,
            worker_url,
            cf_token_file,
            cf_token_stdin,
            cf_token_env,
            base_url,
            target,
            skip_direct,
            candidate,
            candidates_file,
            speed_bytes,
            speed_top,
            timeout,
            ca_file,
            allow_http,
            json: json_mode,
        } => {
            let cfg = load_effective_config(config.as_deref())?;
            let cf_proxy_cfg = cfg.relays.get("cf-proxy").cloned().unwrap_or_default();
            let cf_r2_cfg = cfg.relays.get("cf-r2").cloned().unwrap_or_default();
            let ol_cfg = cfg.relays.get("openlist").cloned().unwrap_or_default();

            let eff_worker_url = worker_url
                .or_else(|| std::env::var("DRILL_CF_WORKER_URL").ok())
                .or(cf_proxy_cfg.worker_url.clone())
                .or(cf_r2_cfg.worker_url.clone());
            let eff_openlist_url = base_url
                .or_else(|| std::env::var("DRILL_OPENLIST_URL").ok())
                .or(ol_cfg.base_url);
            let token_env = cf_proxy_cfg
                .token_env
                .or(cf_r2_cfg.token_env)
                .unwrap_or(cf_token_env);
            let cfg_tok_file = cf_proxy_cfg.token_file.or(cf_r2_cfg.token_file);
            let cf_token = if cf_token_file.is_some() || cf_token_stdin {
                read_secret(
                    cf_token_file.as_deref(),
                    cf_token_stdin,
                    Some(&token_env),
                    false,
                    "CF Worker TRANSIT_TOKEN",
                )?
            } else {
                match read_secret(
                    None,
                    false,
                    Some(&token_env),
                    false,
                    "CF Worker TRANSIT_TOKEN",
                )? {
                    Some(t) => Some(t),
                    None => match &cfg_tok_file {
                        Some(tf) => read_secret(
                            Some(Path::new(tf)),
                            false,
                            None,
                            false,
                            "CF Worker TRANSIT_TOKEN",
                        )?,
                        None => None,
                    },
                }
            };

            let (report, exit_code) = run_doctor(DoctorOptions {
                worker_url: eff_worker_url.as_deref(),
                cf_token: cf_token.as_deref(),
                cf_token_env: &token_env,
                openlist_url: eff_openlist_url.as_deref(),
                target: &target,
                skip_direct,
                candidates: &candidate,
                candidates_file: candidates_file.as_deref(),
                speed_bytes,
                speed_top_k: speed_top,
                timeout,
                ca_file: ca_file.as_deref(),
                allow_http,
            })
            .await?;

            if json_mode {
                println!("{}", serde_json::to_string_pretty(&report).unwrap());
            } else {
                println!("{}", format_doctor_report(&report));
            }
            Ok(exit_code)
        }
    }
}
