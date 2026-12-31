use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use reqwest::Method;
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use url::Url;

use crate::client::{
    fetch_http_range_to_offset, probe_http_source, resolve_chunk_mib,
    run_chunked_download_with_options, ChunkedDownloadOptions, DirectPartFetchFn, DownloadReport,
    EdgeIpGetter, EdgeIpRotator, HttpClient, RecheckFn,
};
use crate::error::{DrillError, Result};
use crate::relays::direct::download_single_stream_retry;
use crate::relays::ProbeInfo;
use crate::source::{validate_base_origin, SourceTarget, TargetKind};

#[derive(Clone)]
pub struct OpenListRelay {
    pub http_api: HttpClient,
    pub http_data: HttpClient,
    pub base: String,
    pub origin: (String, String),
    pub token: String,
    pub path_password: String,
}

impl OpenListRelay {
    #[allow(clippy::too_many_arguments)]
    pub async fn connect(
        http_api: HttpClient,
        http_data: HttpClient,
        base_url: &str,
        username: &str,
        password: Option<&str>,
        token: Option<&str>,
        path_password: &str,
        allow_http: bool,
    ) -> Result<Self> {
        let base = validate_base_origin(base_url, allow_http, "openlist-base-url")?;
        let parsed = Url::parse(&base)
            .map_err(|_| DrillError::Download("无效 OpenList 域名".to_string()))?;
        let origin = (
            parsed.scheme().to_string(),
            format!(
                "{}{}",
                parsed.host_str().unwrap_or(""),
                parsed.port().map(|p| format!(":{p}")).unwrap_or_default()
            ),
        );

        let tok = if let Some(t) = token {
            t.to_string()
        } else if let Some(pw) = password {
            let body = json!({ "username": username, "password": pw });
            let data = Self::api_call(&http_api, &base, "/api/auth/login", &body, None).await?;
            let t_val = data
                .get("token")
                .and_then(|v| v.as_str())
                .ok_or_else(|| DrillError::Download("OpenList 登录未返回有效 token".to_string()))?;
            if t_val.is_empty() || t_val.contains('\n') || t_val.contains('\r') {
                return Err(DrillError::Download(
                    "OpenList 登录未返回有效 token".to_string(),
                ));
            }
            t_val.to_string()
        } else {
            return Err(DrillError::Download(
                "openlist 模块需要密码或 API token".to_string(),
            ));
        };

        Ok(Self {
            http_api,
            http_data,
            base,
            origin,
            token: tok,
            path_password: path_password.to_string(),
        })
    }

    async fn api_call(
        http: &HttpClient,
        base: &str,
        route: &str,
        payload: &Value,
        token: Option<&str>,
    ) -> Result<Value> {
        let mut hdrs = HashMap::new();
        if let Some(tok) = token {
            hdrs.insert("Authorization".to_string(), tok.to_string());
        }
        let resp = http
            .request(
                &format!("{base}{route}"),
                Method::POST,
                Some(payload),
                None,
                Some(&hdrs),
                None,
                4 * 1024 * 1024,
                false,
            )
            .await
            .map_err(|e| match e {
                DrillError::Retryable(m) => {
                    DrillError::Download(format!("OpenList {route} 失败：{m}"))
                }
                other => other,
            })?;
        if resp.status != 200 {
            return Err(DrillError::Download(format!(
                "OpenList {route} 失败：HTTP {}",
                resp.status
            )));
        }
        let bytes = resp
            .data
            .ok_or_else(|| DrillError::Download("OpenList API 无响应体".to_string()))?;
        let parsed: Value = serde_json::from_slice(&bytes)
            .map_err(|_| DrillError::Download("OpenList API 响应格式不符".to_string()))?;
        if parsed.get("code").and_then(|v| v.as_i64()) != Some(200) {
            return Err(DrillError::Download(format!(
                "OpenList {route} 返回异常 code={}",
                parsed
                    .get("code")
                    .and_then(Value::as_i64)
                    .map_or_else(|| "invalid".to_string(), |code| code.to_string())
            )));
        }
        let data = parsed
            .get("data")
            .filter(|v| v.is_object())
            .cloned()
            .ok_or_else(|| DrillError::Download("OpenList API 响应格式不符".to_string()))?;
        Ok(data)
    }

    async fn resolve_source(&self, path: &str) -> Result<(Value, String, u64)> {
        let data = Self::api_call(
            &self.http_api,
            &self.base,
            "/api/fs/get",
            &json!({ "path": path, "password": self.path_password }),
            Some(&self.token),
        )
        .await?;
        let is_dir = data.get("is_dir").and_then(|v| v.as_bool()).unwrap_or(true);
        let size = data.get("size").and_then(|v| v.as_u64());
        let modified = data.get("modified").and_then(|v| v.as_str()).unwrap_or("");
        if is_dir || size.is_none() || modified.trim().is_empty() {
            return Err(DrillError::Download(
                "OpenList 路径必须是有效文件（不能是目录）".to_string(),
            ));
        }
        let size_val = size.unwrap();
        let raw_url = data.get("raw_url").and_then(|v| v.as_str()).unwrap_or("");
        if raw_url.contains('\\') || raw_url.chars().any(|c| c.is_ascii_control()) {
            return Err(DrillError::Download("OpenList raw_url 无效".into()));
        }
        let base_parsed = Url::parse(&format!("{}/", self.base))
            .map_err(|_| DrillError::Download("OpenList base URL 无效".to_string()))?;
        let joined = base_parsed
            .join(raw_url)
            .map_err(|_| DrillError::Download("OpenList raw_url 无效".to_string()))?;
        let joined_netloc = format!(
            "{}{}",
            joined.host_str().unwrap_or(""),
            joined.port().map(|p| format!(":{p}")).unwrap_or_default()
        );
        let has_sign = joined
            .query_pairs()
            .any(|(k, v)| k == "sign" && !v.is_empty());
        let valid_prefix = joined.path().starts_with("/api/p/") || joined.path().starts_with("/p/");
        if (joined.scheme().to_string(), joined_netloc) != self.origin
            || !valid_prefix
            || !has_sign
            || !joined.username().is_empty()
            || joined.password().is_some()
        {
            return Err(DrillError::Download(
                "需要同源且带签名的 OpenList /api/p/ 或 /p/ 下载链接；请核对挂载配置".to_string(),
            ));
        }
        let meta = json!({
            "relay": "openlist",
            "base_url": self.base,
            "path": path,
            "size": size_val,
            "modified": modified,
        });
        Ok((meta, joined.to_string(), size_val))
    }

    pub async fn inspect(&self, path: &str) -> Result<Value> {
        let data = Self::api_call(
            &self.http_api,
            &self.base,
            "/api/fs/get",
            &json!({ "path": path, "password": self.path_password }),
            Some(&self.token),
        )
        .await?;
        let mut out = serde_json::Map::new();
        for key in ["name", "size", "is_dir", "modified", "created"] {
            if let Some(val) = data.get(key) {
                out.insert(key.to_string(), val.clone());
            }
        }
        Ok(Value::Object(out))
    }

    pub async fn list_directory(&self, path: &str, page: u64, per_page: u64) -> Result<Value> {
        if page < 1 || !(1..=200).contains(&per_page) {
            return Err(DrillError::Download(
                "目录查询需 page>=1，per_page 在 1..200 之间".to_string(),
            ));
        }
        let data = Self::api_call(
            &self.http_api,
            &self.base,
            "/api/fs/list",
            &json!({
                "path": path,
                "password": self.path_password,
                "page": page,
                "per_page": per_page,
            }),
            Some(&self.token),
        )
        .await?;
        let content = data
            .get("content")
            .and_then(|v| v.as_array())
            .ok_or_else(|| DrillError::Download("OpenList 目录响应格式不符".to_string()))?;
        let mut filtered = Vec::with_capacity(content.len());
        for item in content {
            if let Some(obj) = item.as_object() {
                let mut entry = serde_json::Map::new();
                for key in ["name", "size", "is_dir", "modified", "created"] {
                    if let Some(v) = obj.get(key) {
                        entry.insert(key.to_string(), v.clone());
                    }
                }
                filtered.push(Value::Object(entry));
            }
        }
        Ok(json!({
            "path": path,
            "page": page,
            "per_page": per_page,
            "total": data.get("total").cloned().unwrap_or(Value::Null),
            "content": filtered,
        }))
    }

    pub async fn probe(&self, target: &SourceTarget) -> Result<ProbeInfo> {
        if target.kind != TargetKind::OpenList {
            return Err(DrillError::Download(
                "openlist 模块需要以 '/' 开头的 OpenList 挂载路径".to_string(),
            ));
        }
        let (_, signed_url, size) = self.resolve_source(&target.source).await?;
        let (actual, ranged, _) = probe_http_source(&self.http_data, &signed_url, None, 0).await?;
        if actual != size {
            return Err(DrillError::Download(
                "OpenList 元数据与签名链接的大小不一致".into(),
            ));
        }
        Ok(ProbeInfo {
            relay: "openlist".to_string(),
            target: target.source.clone(),
            size: Some(size),
            ranged,
            note: "signed same-origin /api/p/ or /p/ link".to_string(),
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
        if target.kind != TargetKind::OpenList {
            return Err(DrillError::Download(
                "openlist 模块需要以 '/' 开头的 OpenList 挂载路径".to_string(),
            ));
        }
        let (mut identity, signed_url, size) = self.resolve_source(&target.source).await?;
        if let Some(exp) = target.expected_size {
            if exp != size {
                return Err(DrillError::Download(format!(
                    "文件大小与清单不一致：清单 {exp}，实际 {size}"
                )));
            }
        }
        let (actual, ranged, validator) =
            probe_http_source(&self.http_data, &signed_url, None, retries).await?;
        if actual != size {
            return Err(DrillError::Download(
                "OpenList 元数据与签名链接的大小不一致".into(),
            ));
        }
        let metadata = identity.clone();
        let relay_clone = self.clone();
        let src_path = target.source.clone();
        let recheck: RecheckFn = Box::new(move || {
            Box::pin(async move {
                let (after, _, _) = relay_clone.resolve_source(&src_path).await?;
                if after != metadata {
                    return Err(DrillError::Download(
                        "OpenList 下载前后源元数据发生变化，拒绝交付".into(),
                    ));
                }
                Ok(None)
            })
        });
        // Keep the expiring signed URL out of the checkpoint.
        let mut headers = HashMap::new();
        if let Some(v) = &validator {
            v.pin(&mut headers);
            identity["http_validator"] = json!(v);
        }
        let http = self.http_data.for_source(validator);
        if !ranged {
            let _slot = match shared_semaphore {
                Some(sem) => Some(
                    sem.acquire_owned()
                        .await
                        .map_err(|_| DrillError::Download("并发调度已取消".into()))?,
                ),
                None => None,
            };
            return download_single_stream_retry(
                &http,
                &signed_url,
                output,
                Some(size),
                target.expected_sha256.as_deref(),
                Some(&headers),
                retries,
                Some(recheck),
            )
            .await;
        }
        let (eff_chunk_mib, chunk_mode) = resolve_chunk_mib(output, size, concurrency, chunk_mib);
        let fetch_direct: DirectPartFetchFn = Arc::new(
            move |_idx, start, end, count, data_path, offset, written_out, on_bytes| {
                let http = http.clone();
                let signed_url = signed_url.clone();
                let headers = headers.clone();
                Box::pin(async move {
                    fetch_http_range_to_offset(
                        &http,
                        &signed_url,
                        start,
                        end,
                        count,
                        size,
                        &data_path,
                        offset,
                        Some(&headers),
                        Some(written_out.as_ref()),
                        Some(on_bytes.as_ref()),
                    )
                    .await
                })
            },
        );

        let http_ip = self.http_data.clone();
        let get_edge_ip: EdgeIpGetter = Arc::new(move || http_ip.current_edge_ip());
        let http_rot = self.http_data.clone();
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
                recheck_source: Some(recheck),
                expected_sha256: target.expected_sha256.clone(),
                on_complete_cleanup: None,
            },
        )
        .await
    }
}
