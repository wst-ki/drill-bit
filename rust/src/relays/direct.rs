use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use serde_json::json;
use tokio::sync::Semaphore;

use crate::client::{
    fetch_http_range_to_offset, get_with_retries, probe_http_range, probe_http_source,
    publish_file, reject_checkpoint_for_fallback, resolve_chunk_mib,
    run_chunked_download_with_options, sha256_file, ChunkedDownloadOptions, DirectPartFetchFn,
    DownloadReport, DownloadTimings, EdgeIpGetter, EdgeIpRotator, HttpClient, PendingFile,
    RecheckFn,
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
    download_single_stream_retry(
        http,
        url,
        output,
        expected_size,
        expected_sha256,
        headers,
        0,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn download_single_stream_retry(
    http: &HttpClient,
    url: &str,
    output: &Path,
    expected_size: Option<u64>,
    expected_sha256: Option<&str>,
    headers: Option<&HashMap<String, String>>,
    retries: usize,
    recheck: Option<RecheckFn>,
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

    reject_checkpoint_for_fallback(&dest)?;
    let bound = expected_size.unwrap_or(8 * 1024 * 1024 * 1024).max(1);
    let pending = PendingFile::new(&dest, "single")?;
    let tmp = &pending.0;

    let res = get_with_retries(http, url, headers, Some(tmp), bound, retries).await;
    if let Err(e) = res {
        return Err(match e {
            DrillError::Retryable(m) => DrillError::Download(format!("直连下载失败：{m}")),
            other => other,
        });
    }
    let resp = res?;
    if resp.status != 200 {
        return Err(DrillError::Download(format!(
            "直连下载失败：HTTP {}",
            resp.status
        )));
    }

    let actual_size = std::fs::metadata(tmp)?.len();
    if let Some(exp) = expected_size {
        if actual_size != exp {
            return Err(DrillError::Download(format!(
                "下载大小不符：期望 {exp}，实际 {actual_size}"
            )));
        }
    }
    let downloaded = Instant::now();
    if let Some(check) = recheck {
        check().await?;
    }
    let rechecked = Instant::now();
    let tmp_for_sha = tmp.clone();
    let actual_sha = tokio::task::spawn_blocking(move || sha256_file(&tmp_for_sha))
        .await
        .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??;
    if let Some(exp) = expected_sha256 {
        if !actual_sha.eq_ignore_ascii_case(exp) {
            return Err(DrillError::Download(format!(
                "SHA-256 校验失败：期望 {exp}，实际 {actual_sha}"
            )));
        }
    }
    reject_checkpoint_for_fallback(&dest)?;
    publish_file(tmp, &dest)?;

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
        storage_mode: "single-stream".to_string(),
        new_completed_bytes: actual_size,
        resumed_bytes: 0,
        download_mbps: mbps,
        download_mibps: mibps,
        timings: DownloadTimings {
            prepare_seconds: 0.0,
            download_seconds: downloaded.duration_since(started).as_secs_f64(),
            source_recheck_seconds: rechecked.duration_since(downloaded).as_secs_f64(),
            merge_verify_seconds: rechecked.elapsed().as_secs_f64(),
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
            return Err(DrillError::Download(
                "direct 模块仅支持 HTTP(S) URL".to_string(),
            ));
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
        self.pull_with_options(
            target,
            output,
            chunk_mib,
            concurrency,
            retries,
            "auto",
            None,
            "",
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn pull_with_options(
        &self,
        target: &SourceTarget,
        output: &Path,
        chunk_mib: Option<usize>,
        concurrency: usize,
        retries: usize,
        storage_mode: &str,
        shared_semaphore: Option<Arc<Semaphore>>,
        progress_prefix: &str,
    ) -> Result<DownloadReport> {
        if target.kind != TargetKind::Http {
            return Err(DrillError::Download(
                "direct 模块仅支持 HTTP(S) URL".to_string(),
            ));
        }
        let (size, ranged, validator) =
            probe_http_source(&self.http, &target.source, Some(&target.headers), retries).await?;
        let mut hdrs = target.headers.clone();
        if let Some(v) = &validator {
            v.pin(&mut hdrs);
        }
        let http = self.http.for_source(validator.clone());
        if let Some(exp) = target.expected_size {
            if exp != size {
                return Err(DrillError::Download(format!(
                    "源大小与清单不一致：清单 {exp}，实际 {size}"
                )));
            }
        }
        if !ranged {
            let _slot = match shared_semaphore {
                Some(sem) => Some(
                    sem.acquire_owned()
                        .await
                        .map_err(|_| DrillError::Download("并发调度已取消".to_string()))?,
                ),
                None => None,
            };
            return download_single_stream_retry(
                &http,
                &target.source,
                output,
                Some(size),
                target.expected_sha256.as_deref(),
                Some(&hdrs),
                retries,
                None,
            )
            .await;
        }

        let (eff_chunk_mib, chunk_mode) = resolve_chunk_mib(output, size, concurrency, chunk_mib);
        let mut identity = json!({
            "relay": "direct",
            "url": target.source,
            "size": size,
        });
        if let Some(v) = validator {
            identity["http_validator"] = json!(v);
        }
        let url = target.source.clone();
        let fetch_direct: DirectPartFetchFn = Arc::new(
            move |_idx, start, end, count, data_path, offset, written_out, on_bytes| {
                let http = http.clone();
                let url = url.clone();
                let hdrs = hdrs.clone();
                Box::pin(async move {
                    fetch_http_range_to_offset(
                        &http,
                        &url,
                        start,
                        end,
                        count,
                        size,
                        &data_path,
                        offset,
                        Some(&hdrs),
                        Some(written_out.as_ref()),
                        Some(on_bytes.as_ref()),
                    )
                    .await
                })
            },
        );
        let http_ip = self.http.clone();
        let get_edge_ip: EdgeIpGetter = Arc::new(move || http_ip.current_edge_ip());
        let http_rot = self.http.clone();
        let on_retry_rotate: EdgeIpRotator =
            Arc::new(move |failed| http_rot.rotate_edge_ip(failed));

        run_chunked_download_with_options(
            output,
            size,
            identity,
            eff_chunk_mib,
            chunk_mode,
            concurrency,
            retries,
            ChunkedDownloadOptions {
                storage_mode: storage_mode.to_string(),
                fetch_part: None,
                fetch_part_direct: Some(fetch_direct),
                shared_semaphore,
                progress_prefix: progress_prefix.to_string(),
                get_edge_ip: Some(get_edge_ip),
                on_retry_rotate: Some(on_retry_rotate),
                recheck_source: None,
                expected_sha256: target.expected_sha256.clone(),
                on_complete_cleanup: None,
            },
        )
        .await
    }
}
