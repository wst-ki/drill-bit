use std::collections::HashMap;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{json, Value};

use crate::config::{
    expand_tilde, read_secret, AppConfig, ChunkSizeSetting, RelayConfig, DEFAULT_LOW_SPEED_LIMIT,
    DEFAULT_LOW_SPEED_TIME, DEFAULT_MAX_R2_INFLIGHT_GIB, DEFAULT_RETRIES, DEFAULT_TIMEOUT_SECONDS,
};
use crate::doctor::{format_doctor_report, run_doctor, DoctorOptions, DEFAULT_DOCTOR_TARGET};
use crate::error::{DrillError, Result};
use crate::manifest::write_private_text;
use crate::source::validate_base_origin;

const RELAY_MENU: &[(&str, &str)] = &[
    (
        "cf-proxy",
        "Cloudflare Worker 零 R2 流式透传（推荐，免绑卡，速度最快）",
    ),
    ("cf-r2", "Cloudflare Worker + R2 分块缓冲（峰值 <= 5 GiB）"),
    ("colab-rclone", "零 CF / 零域名 OneDrive + rclone 直拉"),
    ("openlist", "OpenList 挂载网盘 + 自定义 CF 域名"),
    ("direct", "无中转直连（仅海外或国内友好源站）"),
];

pub struct SetupOptions<'a> {
    pub output: &'a Path,
    pub force: bool,
    pub non_interactive: bool,
    pub relay: Option<&'a str>,
    pub worker_url: Option<&'a str>,
    pub cf_token_file: Option<&'a Path>,
    pub cf_token_stdin: bool,
    pub base_url: Option<&'a str>,
    pub username: Option<&'a str>,
    pub password_file: Option<&'a Path>,
    pub password_stdin: bool,
    pub rclone_remote: Option<&'a str>,
    pub concurrency: usize,
    pub edge_race: Option<bool>,
    pub skip_check: bool,
    pub allow_http: bool,
}

pub(crate) fn config_output_path(
    output: &Path,
    force: bool,
    inputs: &[Option<&Path>],
) -> Result<PathBuf> {
    let dest = std::env::current_dir()?.join(expand_tilde(output));
    if dest.is_symlink() || (dest.exists() && !dest.is_file()) {
        return Err(DrillError::Config(format!(
            "配置文件必须是普通文件: {}",
            dest.display()
        )));
    }
    let name = dest.file_name().unwrap_or_default().to_string_lossy();
    if name.eq_ignore_ascii_case("transit.token")
        || name.eq_ignore_ascii_case("openlist.pass")
        || (dest.exists() && inputs.iter().flatten().any(|p| same_path(p, &dest)))
    {
        return Err(DrillError::Config("配置文件路径不能与凭据文件相同".into()));
    }
    if dest.exists() && !force {
        return Err(DrillError::Config(format!(
            "配置文件已存在，拒绝覆盖: {}（可用 --force 覆盖）",
            dest.display()
        )));
    }
    Ok(dest)
}

fn same_path(source: &Path, dest: &Path) -> bool {
    matches!((expand_tilde(source).canonicalize(), dest.canonicalize()), (Ok(a), Ok(b)) if a == b)
}

fn save_credential(dest: &Path, content: &str, source: Option<&Path>, force: bool) -> Result<()> {
    if dest.exists() && !force {
        #[cfg(unix)]
        let private = {
            use std::os::unix::fs::PermissionsExt;
            dest.metadata()?.permissions().mode() & 0o077 == 0
        };
        #[cfg(not(unix))]
        let private = true;
        if private && !dest.is_symlink() && source.is_some_and(|p| same_path(p, dest)) {
            return Ok(());
        }
        return Err(DrillError::Config(format!(
            "凭据文件已存在，请使用新目录或 --force: {}",
            dest.display()
        )));
    }
    write_private_text(dest, &format!("{content}\n"), force)?;
    Ok(())
}

fn prompt_line(label: &str, default: &str) -> String {
    if default.is_empty() {
        print!("{label}: ");
    } else {
        print!("{label} [{default}]: ");
    }
    let _ = io::stdout().flush();
    let mut buf = String::new();
    let _ = io::stdin().read_line(&mut buf);
    let trimmed = buf.trim();
    if trimmed.is_empty() {
        default.to_string()
    } else {
        trimmed.to_string()
    }
}

fn prompt_bool(label: &str, default: bool) -> bool {
    let hint = if default { "Y/n" } else { "y/N" };
    let raw = prompt_line(&format!("{label} ({hint})"), "").to_ascii_lowercase();
    if raw.is_empty() {
        return default;
    }
    matches!(raw.as_str(), "y" | "yes" | "1" | "true")
}

fn prompt_secret(label: &str) -> String {
    print!("{label}: ");
    let _ = io::stdout().flush();
    #[cfg(unix)]
    let echoed_off = Command::new("stty")
        .arg("-echo")
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    let mut buf = String::new();
    let _ = io::stdin().read_line(&mut buf);
    #[cfg(unix)]
    if echoed_off {
        let _ = Command::new("stty").arg("echo").status();
        println!();
    }
    buf.trim().to_string()
}

fn detect_rclone_remotes() -> Vec<String> {
    let Ok(out) = Command::new("rclone").arg("listremotes").output() else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::trim)
        .filter(|s| s.ends_with(':'))
        .map(ToString::to_string)
        .collect()
}

pub async fn run_setup(opts: SetupOptions<'_>) -> Result<(Value, i32)> {
    let dest = config_output_path(
        opts.output,
        opts.force,
        &[opts.cf_token_file, opts.password_file],
    )?;
    if !(1..=16).contains(&opts.concurrency) {
        return Err(DrillError::Config(
            "concurrency 必须在 1..16 之间".to_string(),
        ));
    }

    let interactive = !opts.non_interactive && io::stdin().is_terminal();

    let chosen_relay = match opts.relay {
        Some(r) => r.to_string(),
        None if interactive => {
            println!("\n=== drill-bit 快速配置向导 ===");
            println!("1) 选择默认中转模块：");
            for (idx, (name, desc)) in RELAY_MENU.iter().enumerate() {
                println!("  {}. {name:<13} - {desc}", idx + 1);
            }
            let raw = prompt_line("输入编号或名称", "1");
            if let Ok(n) = raw.parse::<usize>() {
                if n >= 1 && n <= RELAY_MENU.len() {
                    RELAY_MENU[n - 1].0.to_string()
                } else {
                    raw
                }
            } else {
                raw
            }
        }
        None => {
            return Err(DrillError::Config(
                "非交互模式下必须指定 --relay".to_string(),
            ));
        }
    };

    if !RELAY_MENU.iter().any(|(name, _)| *name == chosen_relay) {
        return Err(DrillError::Config(format!(
            "不支持的中转模块: {chosen_relay}"
        )));
    }

    let cfg_dir = dest.parent().unwrap_or_else(|| Path::new("."));
    let mut token_file_saved: Option<PathBuf> = None;
    let mut password_file_saved: Option<PathBuf> = None;
    let mut cf_token_val: Option<String> = None;
    let mut eff_worker_url: Option<String> = None;
    let mut eff_openlist_url: Option<String> = None;
    let mut eff_concurrency = opts.concurrency;
    let mut eff_edge_race = opts.edge_race.unwrap_or(matches!(
        chosen_relay.as_str(),
        "cf-proxy" | "cf-r2" | "openlist"
    ));
    let mut relays_map: HashMap<String, RelayConfig> = HashMap::new();

    match chosen_relay.as_str() {
        "cf-proxy" | "cf-r2" => {
            let raw_url = match opts.worker_url {
                Some(u) => u.to_string(),
                None if interactive => prompt_line(
                    "2) 输入 Cloudflare Worker 自定义域名（如 https://drill.example.com）",
                    "",
                ),
                None => {
                    return Err(DrillError::Config(format!(
                        "{chosen_relay} 需要 --worker-url"
                    )));
                }
            };
            let valid_url = validate_base_origin(&raw_url, opts.allow_http, "worker-url")?;
            eff_worker_url = Some(valid_url.clone());

            cf_token_val = read_secret(
                opts.cf_token_file,
                opts.cf_token_stdin,
                Some("DRILL_CF_TOKEN"),
                false,
                "CF Worker TRANSIT_TOKEN",
            )?;
            if cf_token_val.is_none() && interactive {
                let entered = prompt_secret(
                    "输入 TRANSIT_TOKEN（掩码输入，将保存至 0600 文件，不会写入 config.json）",
                );
                if !entered.is_empty() {
                    cf_token_val = Some(entered);
                }
            }
            if let Some(tok) = &cf_token_val {
                if tok.is_empty() || tok.contains('\n') || tok.contains('\r') {
                    return Err(DrillError::Config(
                        "CF Worker TRANSIT_TOKEN 格式无效".to_string(),
                    ));
                }
                let tf = cfg_dir.join("transit.token");
                save_credential(&tf, tok, opts.cf_token_file, opts.force)?;
                token_file_saved = Some(tf);
            } else if !opts.non_interactive {
                return Err(DrillError::Config(
                    "缺少 CF Worker TRANSIT_TOKEN".to_string(),
                ));
            }

            if interactive && opts.edge_race.is_none() {
                eff_edge_race = prompt_bool("3) 是否默认启用 --edge-race 自动优选边缘 IP？", true);
            }

            relays_map.insert(
                chosen_relay.clone(),
                RelayConfig {
                    worker_url: Some(valid_url),
                    token_file: token_file_saved.as_ref().map(|p| p.display().to_string()),
                    token_env: Some("DRILL_CF_TOKEN".to_string()),
                    resolve_ip: None,
                    ..Default::default()
                },
            );
        }
        "openlist" => {
            let raw_url = match opts.base_url {
                Some(u) => u.to_string(),
                None if interactive => prompt_line(
                    "2) 输入 OpenList 实例域名（如 https://openlist.example.com）",
                    "",
                ),
                None => return Err(DrillError::Config("openlist 需要 --base-url".to_string())),
            };
            let valid_url = validate_base_origin(&raw_url, opts.allow_http, "openlist-base-url")?;
            eff_openlist_url = Some(valid_url.clone());

            let eff_user = match opts.username {
                Some(u) => u.to_string(),
                None if interactive => prompt_line("OpenList 用户名", "admin"),
                None => "admin".to_string(),
            };
            let mut pw_val = read_secret(
                opts.password_file,
                opts.password_stdin,
                None,
                false,
                "OpenList 密码",
            )?;
            if pw_val.is_none() && interactive {
                let entered = prompt_secret("输入 OpenList 密码（掩码输入，将保存至 0600 文件）");
                if !entered.is_empty() {
                    pw_val = Some(entered);
                }
            }
            if let Some(pw) = &pw_val {
                let pf = cfg_dir.join("openlist.pass");
                save_credential(&pf, pw, opts.password_file, opts.force)?;
                password_file_saved = Some(pf);
            }

            if interactive && opts.edge_race.is_none() {
                eff_edge_race = prompt_bool("3) 是否默认启用 --edge-race 自动优选边缘 IP？", true);
            }

            relays_map.insert(
                "openlist".to_string(),
                RelayConfig {
                    base_url: Some(valid_url),
                    username: Some(eff_user),
                    password_file: password_file_saved
                        .as_ref()
                        .map(|p| p.display().to_string()),
                    resolve_ip: None,
                    ..Default::default()
                },
            );
        }
        "colab-rclone" => {
            let remotes = detect_rclone_remotes();
            if interactive {
                if !remotes.is_empty() {
                    println!("检测到本机 rclone 远端：{}", remotes.join(", "));
                } else {
                    println!("提示：本机未检测到 rclone 或尚未配置远端（如需零 CF 直拉请先安装并配置 rclone）。");
                }
            }
            let raw_remote = match opts.rclone_remote {
                Some(r) => r.to_string(),
                None if interactive => {
                    let def = remotes
                        .first()
                        .map(|r| format!("{r}remote-sensing-staging"))
                        .unwrap_or_else(|| "onedrive:remote-sensing-staging".to_string());
                    prompt_line(
                        "2) 输入默认 rclone 远端路径（如 onedrive:remote-sensing-staging）",
                        &def,
                    )
                }
                None => {
                    return Err(DrillError::Config(
                        "colab-rclone 需要有效的 --rclone-remote（例如 onedrive:remote-sensing-staging）"
                            .to_string(),
                    ));
                }
            };
            if raw_remote.trim().is_empty() || !raw_remote.contains(':') {
                return Err(DrillError::Config(
                    "colab-rclone 需要有效的 --rclone-remote（例如 onedrive:remote-sensing-staging）"
                        .to_string(),
                ));
            }
            eff_edge_race = false;
            relays_map.insert(
                "colab-rclone".to_string(),
                RelayConfig {
                    rclone_remote: Some(raw_remote.trim().trim_end_matches('/').to_string()),
                    pull_via: Some("rclone".to_string()),
                    openlist_prefix: None,
                    ..Default::default()
                },
            );
        }
        "direct" => {
            eff_edge_race = false;
            if interactive {
                let raw_c = prompt_line(
                    "2) 输入默认并发线程数 (1..16)",
                    &eff_concurrency.to_string(),
                );
                if let Ok(n) = raw_c.parse::<usize>() {
                    if (1..=16).contains(&n) {
                        eff_concurrency = n;
                    }
                }
            }
        }
        _ => unreachable!(),
    }

    let app_cfg = AppConfig {
        default_relay: Some(chosen_relay.clone()),
        chunk_mib: Some(ChunkSizeSetting::Auto),
        concurrency: Some(eff_concurrency),
        edge_race: Some(eff_edge_race),
        max_r2_inflight_gib: Some(DEFAULT_MAX_R2_INFLIGHT_GIB),
        retries: Some(DEFAULT_RETRIES),
        timeout_seconds: Some(DEFAULT_TIMEOUT_SECONDS),
        low_speed_limit: Some(DEFAULT_LOW_SPEED_LIMIT),
        low_speed_time: Some(DEFAULT_LOW_SPEED_TIME),
        relays: relays_map,
    };
    let json_text = serde_json::to_string_pretty(&app_cfg)
        .map_err(|e| DrillError::Config(format!("配置序列化失败: {e}")))?
        + "\n";
    write_private_text(&dest, &json_text, opts.force)?;

    let next_cmd = "drill pull https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif";
    let mut result = json!({
        "config_path": dest.display().to_string(),
        "default_relay": chosen_relay,
        "edge_race": eff_edge_race,
        "concurrency": eff_concurrency,
        "token_file": token_file_saved.as_ref().map(|p| p.display().to_string()),
        "password_file": password_file_saved.as_ref().map(|p| p.display().to_string()),
        "next_command": next_cmd,
    });

    if !opts.skip_check && matches!(chosen_relay.as_str(), "cf-proxy" | "cf-r2" | "openlist") {
        let (report, doc_rc) = run_doctor(DoctorOptions {
            worker_url: eff_worker_url.as_deref(),
            cf_token: cf_token_val.as_deref(),
            cf_token_env: "DRILL_CF_TOKEN",
            openlist_url: eff_openlist_url.as_deref(),
            target: DEFAULT_DOCTOR_TARGET,
            skip_direct: true,
            candidates: &[],
            candidates_file: None,
            speed_bytes: 1024 * 1024,
            speed_top_k: 3,
            timeout: 6,
            ca_file: None,
            allow_http: opts.allow_http,
        })
        .await?;
        result["doctor_ok"] = json!(doc_rc == 0);
        if !opts.non_interactive {
            println!("\n{}", format_doctor_report(&report));
        }
    }

    if !opts.non_interactive {
        println!("\n配置已写入: {} (0600)", dest.display());
        if let Some(tf) = &token_file_saved {
            println!("令牌已写入: {} (0600，未嵌入 config.json)", tf.display());
        }
        if let Some(pf) = &password_file_saved {
            println!("密码已写入: {} (0600，未嵌入 config.json)", pf.display());
        }
        println!("下一步可直接执行一行命令拉取：\n  {next_cmd}");
    }

    Ok((result, 0))
}
