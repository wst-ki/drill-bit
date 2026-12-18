use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use reqwest::Method;
use serde_json::json;

use crate::client::{
    fetch_http_range_part, probe_http_range, resolve_chunk_mib, run_chunked_download, sha256_file,
    DownloadReport, DownloadTimings, HttpClient, PartFetchFn,
};
use crate::error::{DrillError, Result};
use crate::relays::ProbeInfo;
use crate::source::{SourceTarget, TargetKind};

pub async fn download_single_stream(
    http: &HttpClient,
    url: &str,
    output: &Path,
    expected_size: Option<u64>,
    expected_sha256: Option<&str>,
    headers: Option<&HashMap<String, String>>,
) -> Result<DownloadReport> {
    let started = Instant::now();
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

    let bound = expected_size.filter(|&s| s > 0).unwrap_or(8 * 1024 * 1024 * 1024);
    let dest_name = dest
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| DrillError::Download("无效输出文件名".to_string()))?;
    let tmp = parent.join(format!(".{dest_name}.single-{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);

    let res = http
        .request(
            url,
            Method::GET,
            None,
            Some(&tmp),
            headers,
            None,
            bound,
            false,
        )
        .await;
    if let Err(e) = res {
        let _ = std::fs::remove_file(&tmp);
        return Err(match e {
            DrillError::Retryable(m) => DrillError::Download(format!("直连下载失败：{m}")),
            other => other,
        });
    }
    let resp = res?;
    if resp.status != 200 && resp.status != 206 {
        let _ = std::fs::remove_file(&tmp);
        return Err(DrillError::Download(format!(
            "直连下载失败：HTTP {}",
            resp.status
        )));
    }

    let actual_size = std::fs::metadata(&tmp)?.len();
    if let Some(exp) = expected_size {
        if actual_size != exp {
            let _ = std::fs::remove_file(&tmp);
            return Err(DrillError::Download(format!(
                "下载大小不符：期望 {exp}，实际 {actual_size}"
            )));
        }
    }
    let tmp_for_sha = tmp.clone();
    let actual_sha = tokio::task::spawn_blocking(move || sha256_file(&tmp_for_sha))
        .await
        .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??;
    if let Some(exp) = expected_sha256 {
        if actual_sha.to_ascii_lowercase() != exp.to_ascii_lowercase() {
            let _ = std::fs::remove_file(&tmp);
            return Err(DrillError::Download(format!(
                "SHA-256 校验失败：期望 {exp}，实际 {actual_sha}"
            )));
        }
    }
    std::fs::rename(&tmp, &dest)?;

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
        expected_sha256_verified: expected_sha256.is_some(),
        seconds_this_run: r3,
        concurrency: 1,
        chunk_mib: 0,
        chunk_mode: "single-stream".to_string(),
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

pub struct DirectRelay {
    pub http: HttpClient,
}

impl DirectRelay {
    pub async fn probe(&self, target: &SourceTarget) -> Result<ProbeInfo> {
        if target.kind != TargetKind::Http {
            return Err(DrillError::Download("direct 模块仅支持 HTTP(S) URL".to_string()));
        }
        let (size, ranged) =
            probe_http_range(&self.http, &target.source, Some(&target.headers)).await?;
        Ok(ProbeInfo {
            relay: "direct".to_string(),
            target: target.source.clone(),
            size: Some(size),
            ranged,
            note: String::new(),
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
        if target.kind != TargetKind::Http {
            return Err(DrillError::Download("direct 模块仅支持 HTTP(S) URL".to_string()));
        }
        let (size, ranged) =
            probe_http_range(&self.http, &target.source, Some(&target.headers)).await?;
        if let Some(exp) = target.expected_size {
            if exp != size {
                return Err(DrillError::Download(format!(
                    "源大小与清单不一致：清单 {exp}，实际 {size}"
                )));
            }
        }
        if !ranged {
            return download_single_stream(
                &self.http,
                &target.source,
                output,
                Some(size),
                target.expected_sha256.as_deref(),
                Some(&target.headers),
            )
            .await;
        }

        let (eff_chunk_mib, chunk_mode) = resolve_chunk_mib(output, size, concurrency, chunk_mib);
        let identity = json!({
            "relay": "direct",
            "url": target.source,
            "size": size,
        });
        let http = self.http.clone();
        let url = target.source.clone();
        let hdrs = target.headers.clone();
        let fetch_part: PartFetchFn = Arc::new(move |_idx, start, end, count, part_path| {
            let http = http.clone();
            let url = url.clone();
            let hdrs = hdrs.clone();
            Box::pin(async move {
                fetch_http_range_part(
                    &http,
                    &url,
                    start,
                    end,
                    count,
                    size,
                    &part_path,
                    Some(&hdrs),
                )
                .await
            })
        });

        run_chunked_download(
            output,
            size,
            identity,
            fetch_part,
            eff_chunk_mib,
            chunk_mode,
            concurrency,
            retries,
            None,
            target.expected_sha256.as_deref(),
            None,
        )
        .await
    }
}
