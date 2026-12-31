use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use serde_json::json;
use tokio::sync::Semaphore;
use url::form_urlencoded;

use crate::client::{
    fetch_http_range_to_offset, probe_http_range, probe_http_source, resolve_chunk_mib,
    run_chunked_download_with_options, ChunkedDownloadOptions, DirectPartFetchFn, DownloadReport,
    EdgeIpGetter, EdgeIpRotator, HttpClient,
};
use crate::error::{DrillError, Result};
use crate::relays::direct::download_single_stream_retry;
use crate::relays::ProbeInfo;
use crate::source::{validate_base_origin, SourceTarget, TargetKind};

pub struct CfProxyRelay {
    pub http: HttpClient,
    pub base: String,
    pub token: String,
}

impl CfProxyRelay {
    pub fn new(http: HttpClient, worker_url: &str, token: &str, allow_http: bool) -> Result<Self> {
        let base = validate_base_origin(worker_url, allow_http, "worker-url")?;
        if token.is_empty() {
            return Err(DrillError::Download(
                "cf-proxy 需要 TRANSIT_TOKEN".to_string(),
            ));
        }
        Ok(Self {
            http,
            base,
            token: token.to_string(),
        })
    }

    fn proxy_url(&self, upstream_url: &str) -> String {
        let encoded: String = form_urlencoded::byte_serialize(upstream_url.as_bytes()).collect();
        format!("{}/proxy?url={encoded}", self.base)
    }

    fn build_headers(&self, target: &SourceTarget) -> Result<HashMap<String, String>> {
        let mut headers = HashMap::new();
        headers.insert(
            "Authorization".to_string(),
            format!("Bearer {}", self.token),
        );
        if !target.headers.is_empty() {
            let encoded = serde_json::to_string(&target.headers)
                .map_err(|e| DrillError::Download(format!("请求头编码失败: {e}")))?;
            headers.insert("X-Drill-Upstream-Headers".to_string(), encoded);
        }
        Ok(headers)
    }

    pub async fn probe(&self, target: &SourceTarget) -> Result<ProbeInfo> {
        if target.kind != TargetKind::Http {
            return Err(DrillError::Download(
                "cf-proxy 仅支持 HTTP(S) URL".to_string(),
            ));
        }
        let proxy_url = self.proxy_url(&target.source);
        let hdrs = self.build_headers(target)?;
        let (size, ranged) = probe_http_range(&self.http, &proxy_url, Some(&hdrs)).await?;
        Ok(ProbeInfo {
            relay: "cf-proxy".to_string(),
            target: target.source.clone(),
            size: Some(size),
            ranged,
            note: "zero R2 storage; Range pass-through".to_string(),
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
                "cf-proxy 仅支持 HTTP(S) URL".to_string(),
            ));
        }
        let proxy_url = self.proxy_url(&target.source);
        let mut hdrs = self.build_headers(target)?;
        let (size, ranged, validator) =
            probe_http_source(&self.http, &proxy_url, Some(&hdrs), retries).await?;
        if let Some(v) = &validator {
            let mut pinned = target.clone();
            v.pin(&mut pinned.headers);
            hdrs = self.build_headers(&pinned)?;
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
                &proxy_url,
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
            "relay": "cf-proxy",
            "worker": self.base,
            "url": target.source,
            "size": size,
        });
        if let Some(v) = validator {
            identity["http_validator"] = json!(v);
        }
        let fetch_direct: DirectPartFetchFn = Arc::new(
            move |_idx, start, end, count, data_path, offset, written_out, on_bytes| {
                let http = http.clone();
                let proxy_url = proxy_url.clone();
                let hdrs = hdrs.clone();
                Box::pin(async move {
                    fetch_http_range_to_offset(
                        &http,
                        &proxy_url,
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
