use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use serde_json::json;
use url::form_urlencoded;

use crate::client::{
    fetch_http_range_part, probe_http_range, resolve_chunk_mib, run_chunked_download,
    DownloadReport, HttpClient, PartFetchFn,
};
use crate::error::{DrillError, Result};
use crate::relays::direct::download_single_stream;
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
            return Err(DrillError::Download("cf-proxy 需要 TRANSIT_TOKEN".to_string()));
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
        headers.insert("Authorization".to_string(), format!("Bearer {}", self.token));
        if !target.headers.is_empty() {
            let encoded = serde_json::to_string(&target.headers)
                .map_err(|e| DrillError::Download(format!("请求头编码失败: {e}")))?;
            headers.insert("X-Drill-Upstream-Headers".to_string(), encoded);
        }
        Ok(headers)
    }

    pub async fn probe(&self, target: &SourceTarget) -> Result<ProbeInfo> {
        if target.kind != TargetKind::Http {
            return Err(DrillError::Download("cf-proxy 仅支持 HTTP(S) URL".to_string()));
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
        if target.kind != TargetKind::Http {
            return Err(DrillError::Download("cf-proxy 仅支持 HTTP(S) URL".to_string()));
        }
        let proxy_url = self.proxy_url(&target.source);
        let hdrs = self.build_headers(target)?;
        let (size, ranged) = probe_http_range(&self.http, &proxy_url, Some(&hdrs)).await?;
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
                &proxy_url,
                output,
                Some(size),
                target.expected_sha256.as_deref(),
                Some(&hdrs),
            )
            .await;
        }

        let (eff_chunk_mib, chunk_mode) = resolve_chunk_mib(output, size, concurrency, chunk_mib);
        let identity = json!({
            "relay": "cf-proxy",
            "worker": self.base,
            "url": target.source,
            "size": size,
        });
        let http = self.http.clone();
        let fetch_part: PartFetchFn = Arc::new(move |_idx, start, end, count, part_path| {
            let http = http.clone();
            let proxy_url = proxy_url.clone();
            let hdrs = hdrs.clone();
            Box::pin(async move {
                fetch_http_range_part(
                    &http,
                    &proxy_url,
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
