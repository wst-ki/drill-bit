use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use reqwest::Method;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Semaphore;

use crate::client::{
    resolve_chunk_mib, run_chunked_download_with_options, ChunkedDownloadOptions, CleanupFn,
    DirectPartFetchFn, DownloadReport, EdgeIpGetter, EdgeIpRotator, HttpClient,
};
use crate::error::{DrillError, Result};
use crate::relays::ProbeInfo;
use crate::source::{validate_base_origin, SourceTarget, TargetKind};

#[derive(Debug, Deserialize)]
struct TransferPlan {
    job_id: String,
    size: u64,
    #[serde(default = "default_true")]
    ranged: bool,
}

fn default_true() -> bool {
    true
}

pub struct CfR2Relay {
    pub http: HttpClient,
    pub base: String,
    pub token: String,
    pub max_inflight_gib: f64,
}

impl CfR2Relay {
    pub fn new(
        http: HttpClient,
        worker_url: &str,
        token: &str,
        max_inflight_gib: f64,
        allow_http: bool,
    ) -> Result<Self> {
        let base = validate_base_origin(worker_url, allow_http, "worker-url")?;
        if token.is_empty() {
            return Err(DrillError::Download("cf-r2 需要 TRANSIT_TOKEN".to_string()));
        }
        if max_inflight_gib <= 0.0 || max_inflight_gib > 9.5 {
            return Err(DrillError::Download(
                "max_inflight_gib 建议保持在 (0, 9.5] 内（默认 5.0 GiB 以防超出 R2 10 GB 免费额度）"
                    .to_string(),
            ));
        }
        Ok(Self {
            http,
            base,
            token: token.to_string(),
            max_inflight_gib,
        })
    }

    fn auth_headers(&self) -> HashMap<String, String> {
        let mut h = HashMap::new();
        h.insert("Authorization".to_string(), format!("Bearer {}", self.token));
        h
    }

    async fn create_plan(&self, target: &SourceTarget, chunk_mib: usize) -> Result<TransferPlan> {
        let mut payload = json!({
            "url": target.source,
            "chunk_size_mb": chunk_mib,
        });
        if !target.headers.is_empty() {
            payload["upstream_headers"] = json!(target.headers);
        }
        let resp = self
            .http
            .request(
                &format!("{}/transfer", self.base),
                Method::POST,
                Some(&payload),
                None,
                Some(&self.auth_headers()),
                None,
                4 * 1024 * 1024,
                false,
            )
            .await
            .map_err(|e| match e {
                DrillError::Retryable(m) => DrillError::Download(format!("cf-r2 创建任务失败：{m}")),
                other => other,
            })?;
        if resp.status != 200 {
            return Err(DrillError::Download(format!(
                "cf-r2 创建任务失败：HTTP {}",
                resp.status
            )));
        }
        let bytes = resp
            .data
            .ok_or_else(|| DrillError::Download("cf-r2 未返回计划响应".to_string()))?;
        let plan: TransferPlan = serde_json::from_slice(&bytes)
            .map_err(|_| DrillError::Download("cf-r2 返回了无效 JSON 计划".to_string()))?;
        if plan.job_id.is_empty() {
            return Err(DrillError::Download("cf-r2 计划缺少 job_id".to_string()));
        }
        Ok(plan)
    }

    pub async fn probe(&self, target: &SourceTarget) -> Result<ProbeInfo> {
        if target.kind != TargetKind::Http {
            return Err(DrillError::Download("cf-r2 仅支持 HTTP(S) URL".to_string()));
        }
        let plan = self.create_plan(target, 128).await?;
        let note = if plan.ranged {
            "sliding window R2 transit"
        } else {
            "upstream lacks HTTP 206 Range; use cf-proxy or colab-rclone"
        };
        Ok(ProbeInfo {
            relay: "cf-r2".to_string(),
            target: target.source.clone(),
            size: Some(plan.size),
            ranged: plan.ranged,
            note: note.to_string(),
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
        self.pull_with_options(target, output, chunk_mib, concurrency, retries, "auto", None, "")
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
            return Err(DrillError::Download("cf-r2 仅支持 HTTP(S) URL".to_string()));
        }
        let initial_chunk_mib = chunk_mib.unwrap_or(128);
        let mut plan = self.create_plan(target, initial_chunk_mib).await?;
        if let Some(exp) = target.expected_size {
            if exp != plan.size {
                return Err(DrillError::Download(format!(
                    "源大小与清单不一致：清单 {exp}，实际 {}",
                    plan.size
                )));
            }
        }
        if !plan.ranged {
            return Err(DrillError::Download(
                "上游不支持 HTTP 206 Range，无法走 cf-r2 分块；请改用 --relay cf-proxy 或 colab-rclone"
                    .to_string(),
            ));
        }

        let (mut eff_chunk_mib, chunk_mode) =
            resolve_chunk_mib(output, plan.size, concurrency, chunk_mib);
        if chunk_mib.is_none() {
            let max_r2_chunk_mib = (self.max_inflight_gib * 1024.0).floor().max(1.0) as usize;
            eff_chunk_mib = eff_chunk_mib.min(max_r2_chunk_mib);
        }
        if eff_chunk_mib != initial_chunk_mib {
            plan = self.create_plan(target, eff_chunk_mib).await?;
        }

        let max_inflight_parts = ((self.max_inflight_gib * 1024.0) / (eff_chunk_mib as f64))
            .floor()
            .max(1.0) as usize;
        let r2_slots = Arc::new(Semaphore::new(max_inflight_parts));
        let identity = json!({
            "relay": "cf-r2",
            "worker": self.base,
            "url": target.source,
            "size": plan.size,
            "chunk_mib": eff_chunk_mib,
        });

        let http = self.http.clone();
        let base = self.base.clone();
        let auth = self.auth_headers();
        let job_id = plan.job_id.clone();
        let upstream_headers = target.headers.clone();

        let fetch_direct: DirectPartFetchFn = Arc::new(
            move |index, _req_start, _end, count, data_path, target_offset, _written_out, on_bytes| {
                let http = http.clone();
                let base = base.clone();
                let auth = auth.clone();
                let job_id = job_id.clone();
                let upstream_headers = upstream_headers.clone();
                let r2_slots = r2_slots.clone();

                Box::pin(async move {
                    let _r2_permit = r2_slots
                        .acquire_owned()
                        .await
                        .map_err(|_| DrillError::Download("R2 窗口信号量已关闭".to_string()))?;

                    let part_url = format!("{base}/transfer/{job_id}/part/{index}");
                    let stage_payload = if upstream_headers.is_empty() {
                        json!({})
                    } else {
                        json!({ "upstream_headers": upstream_headers })
                    };

                    let post_resp = http
                        .request(
                            &part_url,
                            Method::POST,
                            Some(&stage_payload),
                            None,
                            Some(&auth),
                            None,
                            4 * 1024 * 1024,
                            false,
                        )
                        .await?;
                    if post_resp.status != 200 {
                        if post_resp.status == 429 || post_resp.status >= 500 {
                            return Err(DrillError::Retryable(format!(
                                "R2 写入分块 {index} 临时失败：HTTP {}",
                                post_resp.status
                            )));
                        }
                        return Err(DrillError::Download(format!(
                            "R2 写入分块 {index} 失败：HTTP {}",
                            post_resp.status
                        )));
                    }

                    // R2 GET returns full part (HTTP 200), so pass None for written_out to avoid partial offset persistence.
                    let get_res = http
                        .request_to_offset(
                            &part_url,
                            Method::GET,
                            &data_path,
                            target_offset,
                            Some(&auth),
                            None,
                            Some(200),
                            None,
                            count,
                            None,
                            Some(on_bytes.as_ref()),
                        )
                        .await;

                    // Always delete staged R2 part immediately after consumption or failure before releasing slot.
                    let _ = http
                        .request(
                            &part_url,
                            Method::DELETE,
                            None,
                            None,
                            Some(&auth),
                            None,
                            1024 * 1024,
                            false,
                        )
                        .await;

                    let get_resp = get_res?;
                    if get_resp.bytes_written != count {
                        return Err(DrillError::Retryable(format!(
                            "R2 分块 {index} 落盘字节数不符（{}/{count}）",
                            get_resp.bytes_written
                        )));
                    }
                    Ok(())
                })
            },
        );

        let http_cleanup = self.http.clone();
        let base_cleanup = self.base.clone();
        let auth_cleanup = self.auth_headers();
        let job_id_cleanup = plan.job_id.clone();
        let cleanup: CleanupFn = Box::new(move || {
            Box::pin(async move {
                let _ = http_cleanup
                    .request(
                        &format!("{base_cleanup}/transfer/{job_id_cleanup}"),
                        Method::DELETE,
                        None,
                        None,
                        Some(&auth_cleanup),
                        None,
                        1024 * 1024,
                        false,
                    )
                    .await;
            })
        });

        let http_ip = self.http.clone();
        let get_edge_ip: EdgeIpGetter = Arc::new(move || http_ip.current_edge_ip());
        let http_rot = self.http.clone();
        let on_retry_rotate: EdgeIpRotator =
            Arc::new(move |failed| http_rot.rotate_edge_ip(failed));

        run_chunked_download_with_options(
            output,
            plan.size,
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
                on_complete_cleanup: Some(cleanup),
            },
        )
        .await
    }
}
