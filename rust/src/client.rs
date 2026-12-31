use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{IsTerminal, Read, Seek, SeekFrom, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fs2::FileExt;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use reqwest::{Certificate, Method};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;
use url::Url;

use crate::error::{DrillError, Result};

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub data: Option<Vec<u8>>,
    pub bytes_written: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct HttpValidator {
    header: String,
    value: String,
}

impl HttpValidator {
    fn from_headers(headers: &HashMap<String, String>) -> Option<Self> {
        if let Some(etag) = headers.get("etag") {
            if etag.len() >= 2
                && etag.starts_with('"')
                && etag.ends_with('"')
                && etag[1..etag.len() - 1]
                    .bytes()
                    .all(|b| b.is_ascii_graphic() && b != b'"')
            {
                return Some(Self {
                    header: "etag".to_string(),
                    value: etag.clone(),
                });
            }
        }
        headers
            .get("last-modified")
            .filter(|s| !s.is_empty() && s.bytes().all(|b| b == b' ' || b.is_ascii_graphic()))
            .map(|s| Self {
                header: "last-modified".to_string(),
                value: s.clone(),
            })
    }

    pub(crate) fn is_valid(&self) -> bool {
        let fields = HashMap::from([(self.header.clone(), self.value.clone())]);
        Self::from_headers(&fields).as_ref() == Some(self)
    }

    pub(crate) fn pin(&self, headers: &mut HashMap<String, String>) {
        let name = if self.header == "etag" {
            "If-Match"
        } else {
            "If-Unmodified-Since"
        };
        headers.retain(|k, _| !k.eq_ignore_ascii_case(name));
        headers.insert(name.to_string(), self.value.clone());
    }

    fn check(&self, status: u16, headers: &HashMap<String, String>) -> Result<()> {
        if status == 412
            || (matches!(status, 200 | 206) && headers.get(&self.header) != Some(&self.value))
        {
            return Err(DrillError::Download(format!(
                "源文件版本已变化或缺少 {}，拒绝混合不同版本",
                self.header
            )));
        }
        Ok(())
    }
}

type ClientPool = HashMap<(String, u16, Option<IpAddr>), reqwest::Client>;

#[derive(Clone)]
pub struct HttpClient {
    edge_pool: Arc<Vec<IpAddr>>,
    edge_index: Arc<AtomicUsize>,
    timeout: u64,
    low_speed_limit: u64,
    low_speed_time: u64,
    ca_cert: Option<Certificate>,
    allow_http: bool,
    follow_redirects: bool,
    validator: Option<HttpValidator>,
    clients: Arc<Mutex<ClientPool>>,
}

impl HttpClient {
    pub fn new(
        resolve_ip: Option<&str>,
        timeout: u64,
        low_speed_limit: u64,
        low_speed_time: u64,
        ca_file: Option<&Path>,
        allow_http: bool,
        follow_redirects: bool,
    ) -> Result<Self> {
        let pool: Vec<String> = match resolve_ip {
            Some(raw) => vec![raw.to_string()],
            None => Vec::new(),
        };
        Self::new_with_edge_pool(
            &pool,
            timeout,
            low_speed_limit,
            low_speed_time,
            ca_file,
            allow_http,
            follow_redirects,
        )
    }

    pub fn new_with_edge_pool(
        edge_ips: &[String],
        timeout: u64,
        low_speed_limit: u64,
        low_speed_time: u64,
        ca_file: Option<&Path>,
        allow_http: bool,
        follow_redirects: bool,
    ) -> Result<Self> {
        if timeout == 0 {
            return Err(DrillError::Download("timeout 必须大于 0".to_string()));
        }
        let mut parsed_pool: Vec<IpAddr> = Vec::new();
        let mut seen: HashSet<IpAddr> = HashSet::new();
        for raw in edge_ips {
            let ip = raw
                .trim()
                .parse::<IpAddr>()
                .map_err(|_| DrillError::Download(format!("无效的入口 IP 地址: {raw}")))?;
            if seen.insert(ip) {
                parsed_pool.push(ip);
            }
        }
        let ca_cert = match ca_file {
            Some(p) => {
                let expanded = crate::config::expand_tilde(p);
                let pem = std::fs::read(&expanded).map_err(|_| {
                    DrillError::Download(format!("CA 证书文件不存在: {}", expanded.display()))
                })?;
                Some(
                    Certificate::from_pem(&pem)
                        .map_err(|e| DrillError::Download(format!("无效的 CA 证书: {e}")))?,
                )
            }
            None => None,
        };
        Ok(Self {
            edge_pool: Arc::new(parsed_pool),
            edge_index: Arc::new(AtomicUsize::new(0)),
            timeout,
            low_speed_limit,
            low_speed_time,
            ca_cert,
            allow_http,
            follow_redirects,
            validator: None,
            clients: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub(crate) fn for_source(&self, validator: Option<HttpValidator>) -> Self {
        // Per-file state stays private, while connection pools and failover remain shared.
        Self {
            validator,
            ..self.clone()
        }
    }

    pub fn current_edge_ip(&self) -> Option<IpAddr> {
        if self.edge_pool.is_empty() {
            return None;
        }
        let idx = self.edge_index.load(Ordering::Relaxed) % self.edge_pool.len();
        Some(self.edge_pool[idx])
    }

    pub fn edge_pool(&self) -> &[IpAddr] {
        &self.edge_pool
    }

    pub fn rotate_edge_ip(&self, failed_ip: Option<IpAddr>) -> Option<IpAddr> {
        let len = self.edge_pool.len();
        if len <= 1 {
            return None;
        }
        let cur_idx = self.edge_index.load(Ordering::Acquire) % len;
        let cur_ip = self.edge_pool[cur_idx];
        if let Some(fail) = failed_ip {
            if cur_ip != fail {
                return None;
            }
        }
        let next_idx = (cur_idx + 1) % len;
        match self.edge_index.compare_exchange(
            cur_idx,
            next_idx,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Some(self.edge_pool[next_idx]),
            Err(_) => None,
        }
    }

    async fn client_for(
        &self,
        host: &str,
        port: u16,
        active_ip: Option<IpAddr>,
    ) -> Result<reqwest::Client> {
        let key = if active_ip.is_some() {
            (host.to_string(), port, active_ip)
        } else {
            (String::new(), 0, None)
        };
        let mut guard = self.clients.lock().await;
        if let Some(c) = guard.get(&key) {
            return Ok(c.clone());
        }
        let policy = if self.follow_redirects {
            Policy::limited(10)
        } else {
            Policy::none()
        };
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(10.min(self.timeout)))
            .redirect(policy);
        if let Some(cert) = &self.ca_cert {
            builder = builder.add_root_certificate(cert.clone());
        }
        if let Some(ip) = active_ip {
            builder = builder.resolve(host, SocketAddr::new(ip, port));
        }
        let built = builder
            .build()
            .map_err(|e| DrillError::Download(format!("初始化 HTTP 客户端失败: {e}")))?;
        guard.insert(key, built.clone());
        Ok(built)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn request(
        &self,
        url_str: &str,
        method: Method,
        json_payload: Option<&serde_json::Value>,
        target: Option<&Path>,
        headers: Option<&HashMap<String, String>>,
        byte_range: Option<&str>,
        max_bytes: u64,
        probe_mode: bool,
    ) -> Result<HttpResponse> {
        if max_bytes == 0 {
            return Err(DrillError::Download("响应大小上限必须大于零".to_string()));
        }
        let parsed =
            Url::parse(url_str).map_err(|_| DrillError::Download("无效的请求 URL".to_string()))?;
        let scheme_ok =
            parsed.scheme() == "https" || (self.allow_http && parsed.scheme() == "http");
        if !scheme_ok {
            return Err(DrillError::Download("不支持的 URL 协议".to_string()));
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| DrillError::Download("URL 缺少主机名".to_string()))?;
        let port = parsed
            .port_or_known_default()
            .unwrap_or(if parsed.scheme() == "http" { 80 } else { 443 });

        let active_ip = self.current_edge_ip();
        let client = self.client_for(host, port, active_ip).await?;
        let actual_method = if json_payload.is_some() && method == Method::GET {
            Method::POST
        } else {
            method
        };
        let mut req = client.request(actual_method, url_str);
        if let Some(hdrs) = headers {
            let mut hmap = HeaderMap::new();
            for (k, v) in hdrs {
                let name = HeaderName::from_bytes(k.as_bytes())
                    .map_err(|_| DrillError::Download(format!("无效请求头名称: {k}")))?;
                let val = HeaderValue::from_str(v)
                    .map_err(|_| DrillError::Download(format!("无效请求头值: {k}")))?;
                hmap.insert(name, val);
            }
            req = req.headers(hmap);
        }
        if let Some(r) = byte_range {
            req = req.header("Range", format!("bytes={r}"));
        }
        if let Some(body) = json_payload {
            req = req.json(body);
        }

        let deadline = Instant::now() + Duration::from_secs(self.timeout);
        let send_wait = deadline.saturating_duration_since(Instant::now());
        let mut resp = tokio::time::timeout(send_wait, req.send())
            .await
            .map_err(|_| DrillError::Retryable("请求超时（等待响应头）".to_string()))?
            .map_err(|e| DrillError::Retryable(format!("网络请求失败: {e}")))?;

        let status = resp.status().as_u16();
        let mut resp_headers = HashMap::new();
        for (k, v) in resp.headers() {
            if let Ok(val) = v.to_str() {
                resp_headers.insert(k.as_str().to_ascii_lowercase(), val.trim().to_string());
            }
        }

        if let Some(validator) = &self.validator {
            validator.check(status, &resp_headers)?;
        }
        if (probe_mode && status != 206) || (target.is_some() && status >= 400) {
            return Ok(HttpResponse {
                status,
                headers: resp_headers,
                data: None,
                bytes_written: 0,
            });
        }

        let expected_cl = resp_headers
            .get("content-length")
            .and_then(|s| s.parse::<u64>().ok());
        if let Some(cl) = expected_cl {
            if cl > max_bytes {
                return Err(DrillError::Download(format!(
                    "响应长度 {cl} 超过上限 {max_bytes}"
                )));
            }
        }

        let mut file_out = if let Some(path) = target {
            Some(tokio::fs::File::create(path).await?)
        } else {
            None
        };
        let mut mem_out: Vec<u8> = Vec::new();
        let mut total: u64 = 0;
        let mut window_bytes: u64 = 0;
        let mut window_started = Instant::now();
        let enforce_stall = !probe_mode && self.low_speed_limit > 0 && self.low_speed_time > 0;

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(DrillError::Retryable("请求超过最大耗时限制".to_string()));
            }
            let step_wait = if enforce_stall {
                remaining.min(Duration::from_secs(self.low_speed_time.max(1)))
            } else {
                remaining
            };

            let chunk = tokio::time::timeout(step_wait, resp.chunk())
                .await
                .map_err(|_| DrillError::Retryable("分块流读取低速停滞超时".to_string()))?
                .map_err(|e| DrillError::Retryable(format!("流式读取异常: {e}")))?;

            let Some(bytes) = chunk else {
                break;
            };
            total += bytes.len() as u64;
            if total > max_bytes {
                return Err(DrillError::Download(format!(
                    "响应字节数超过上限 {max_bytes}"
                )));
            }
            if enforce_stall {
                window_bytes += bytes.len() as u64;
                let elapsed = window_started.elapsed().as_secs_f64();
                if elapsed >= self.low_speed_time as f64 {
                    if (window_bytes as f64) / elapsed < self.low_speed_limit as f64 {
                        return Err(DrillError::Retryable(
                            "触发低速熔断：持续低于阈值".to_string(),
                        ));
                    }
                    window_bytes = 0;
                    window_started = Instant::now();
                }
            }
            if let Some(f) = &mut file_out {
                f.write_all(&bytes).await?;
            } else {
                mem_out.extend_from_slice(&bytes);
            }
        }

        if let Some(mut f) = file_out {
            f.flush().await?;
        }
        if !probe_mode {
            if let Some(cl) = expected_cl {
                if total < cl {
                    return Err(DrillError::Retryable(format!(
                        "响应流提前结束（{total}/{cl} B）"
                    )));
                }
            }
        }

        Ok(HttpResponse {
            status,
            headers: resp_headers,
            data: if target.is_some() {
                None
            } else {
                Some(mem_out)
            },
            bytes_written: total,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn request_to_offset(
        &self,
        url_str: &str,
        method: Method,
        target: &Path,
        target_offset: u64,
        headers: Option<&HashMap<String, String>>,
        byte_range: Option<&str>,
        expected_status: Option<u16>,
        expected_content_range: Option<&str>,
        max_bytes: u64,
        written_out: Option<&AtomicU64>,
        on_bytes: Option<&(dyn Fn(u64) + Send + Sync)>,
    ) -> Result<HttpResponse> {
        if max_bytes == 0 {
            return Err(DrillError::Download("响应大小上限必须大于零".to_string()));
        }
        if let Some(w) = written_out {
            w.store(0, Ordering::Release);
        }
        let parsed =
            Url::parse(url_str).map_err(|_| DrillError::Download("无效的请求 URL".to_string()))?;
        let scheme_ok =
            parsed.scheme() == "https" || (self.allow_http && parsed.scheme() == "http");
        if !scheme_ok {
            return Err(DrillError::Download("不支持的 URL 协议".to_string()));
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| DrillError::Download("URL 缺少主机名".to_string()))?;
        let port = parsed
            .port_or_known_default()
            .unwrap_or(if parsed.scheme() == "http" { 80 } else { 443 });

        let active_ip = self.current_edge_ip();
        let client = self.client_for(host, port, active_ip).await?;
        let mut req = client.request(method, url_str);
        if let Some(hdrs) = headers {
            let mut hmap = HeaderMap::new();
            for (k, v) in hdrs {
                let name = HeaderName::from_bytes(k.as_bytes())
                    .map_err(|_| DrillError::Download(format!("无效请求头名称: {k}")))?;
                let val = HeaderValue::from_str(v)
                    .map_err(|_| DrillError::Download(format!("无效请求头值: {k}")))?;
                hmap.insert(name, val);
            }
            req = req.headers(hmap);
        }
        if let Some(r) = byte_range {
            req = req.header("Range", format!("bytes={r}"));
        }

        let deadline = Instant::now() + Duration::from_secs(self.timeout);
        let send_wait = deadline.saturating_duration_since(Instant::now());
        let mut resp = tokio::time::timeout(send_wait, req.send())
            .await
            .map_err(|_| DrillError::Retryable("请求超时（等待响应头）".to_string()))?
            .map_err(|e| DrillError::Retryable(format!("网络请求失败: {e}")))?;

        let status = resp.status().as_u16();
        let mut resp_headers = HashMap::new();
        for (k, v) in resp.headers() {
            if let Ok(val) = v.to_str() {
                resp_headers.insert(k.as_str().to_ascii_lowercase(), val.trim().to_string());
            }
        }

        // Validate status and Content-Range strictly before opening/writing target.
        if let Some(validator) = &self.validator {
            validator.check(status, &resp_headers)?;
        }
        if let Some(exp_status) = expected_status {
            if status != exp_status {
                if matches!(status, 408 | 429 | 500..) {
                    return Err(DrillError::Retryable(format!(
                        "分块传输临时失败（HTTP {status}）"
                    )));
                }
                return Err(DrillError::Download(format!(
                    "分块传输失败（HTTP {status}）；保留 checkpoint"
                )));
            }
        }
        if let Some(exp_cr) = expected_content_range {
            if resp_headers.get("content-range").map(String::as_str) != Some(exp_cr) {
                return Err(DrillError::Download(
                    "响应 Content-Range 与请求分片不符".to_string(),
                ));
            }
        }

        let expected_cl = resp_headers
            .get("content-length")
            .and_then(|s| s.parse::<u64>().ok());
        if let Some(cl) = expected_cl {
            if cl > max_bytes {
                return Err(DrillError::Download(format!(
                    "响应长度 {cl} 超过上限 {max_bytes}"
                )));
            }
        }

        let std_file = OpenOptions::new().read(true).write(true).open(target)?;
        let mut file_out = tokio::fs::File::from_std(std_file);
        file_out.seek(SeekFrom::Start(target_offset)).await?;

        let mut total: u64 = 0;
        let mut window_bytes: u64 = 0;
        let mut window_started = Instant::now();
        let enforce_stall = self.low_speed_limit > 0 && self.low_speed_time > 0;

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                file_out.flush().await?;
                return Err(DrillError::Retryable("请求超过最大耗时限制".to_string()));
            }
            let step_wait = if enforce_stall {
                remaining.min(Duration::from_secs(self.low_speed_time.max(1)))
            } else {
                remaining
            };

            let chunk = match tokio::time::timeout(step_wait, resp.chunk()).await {
                Ok(Ok(c)) => c,
                Ok(Err(e)) => {
                    file_out.flush().await?;
                    return Err(DrillError::Retryable(format!("流式读取异常: {e}")));
                }
                Err(_) => {
                    file_out.flush().await?;
                    return Err(DrillError::Retryable("分块流读取低速停滞超时".to_string()));
                }
            };

            let Some(bytes) = chunk else {
                break;
            };
            let n = bytes.len() as u64;
            if total + n > max_bytes {
                file_out.flush().await?;
                return Err(DrillError::Download(format!(
                    "响应字节数超过上限 {max_bytes}"
                )));
            }
            file_out.write_all(&bytes).await?;
            total += n;
            if let Some(w) = written_out {
                w.store(total, Ordering::Release);
            }
            if let Some(cb) = on_bytes {
                cb(n);
            }
            if enforce_stall {
                window_bytes += n;
                let elapsed = window_started.elapsed().as_secs_f64();
                if elapsed >= self.low_speed_time as f64 {
                    if (window_bytes as f64) / elapsed < self.low_speed_limit as f64 {
                        file_out.flush().await?;
                        return Err(DrillError::Retryable(
                            "触发低速熔断：持续低于阈值".to_string(),
                        ));
                    }
                    window_bytes = 0;
                    window_started = Instant::now();
                }
            }
        }

        file_out.flush().await?;
        drop(file_out);

        if let Some(cl) = expected_cl {
            if total < cl {
                return Err(DrillError::Retryable(format!(
                    "分块流提前结束（{total}/{cl} B），已保留块内进度"
                )));
            }
        }
        if expected_content_range.is_some() && total < max_bytes {
            return Err(DrillError::Retryable(format!(
                "分块流提前结束（{total}/{max_bytes} B），已保留块内进度"
            )));
        }

        Ok(HttpResponse {
            status,
            headers: resp_headers,
            data: None,
            bytes_written: total,
        })
    }
}

pub fn parse_content_range(header_val: Option<&str>) -> Option<(u64, u64, u64)> {
    let raw = header_val?.trim();
    let rest = raw.strip_prefix("bytes ")?;
    let (range_part, total_part) = rest.split_once('/')?;
    let (start_s, end_s) = range_part.split_once('-')?;
    if [start_s, end_s, total_part]
        .iter()
        .any(|s| s.len() > 20 || !s.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let start: u64 = start_s.parse().ok()?;
    let end: u64 = end_s.parse().ok()?;
    let total: u64 = total_part.parse().ok()?;
    if end < start || end >= total {
        return None;
    }
    Some((start, end, total))
}

pub async fn probe_http_range(
    client: &HttpClient,
    url: &str,
    headers: Option<&HashMap<String, String>>,
) -> Result<(u64, bool)> {
    let (size, ranged, _) = probe_http_source(client, url, headers, 0).await?;
    Ok((size, ranged))
}

/// Retry only a read-only one-byte probe or full GET. A retry of a full GET
/// truncates the temporary target rather than resuming without Range support.
pub(crate) async fn get_with_retries(
    client: &HttpClient,
    url: &str,
    headers: Option<&HashMap<String, String>>,
    target: Option<&Path>,
    max_bytes: u64,
    retries: usize,
) -> Result<HttpResponse> {
    if retries > 5 {
        return Err(DrillError::Download("重试次数必须在 0..5 之间".to_string()));
    }
    let mut attempt = 0;
    loop {
        crate::cli::check_interrupt()?;
        let edge = client.current_edge_ip();
        let probe = target.is_none();
        let result = client
            .request(
                url,
                Method::GET,
                None,
                target,
                headers,
                probe.then_some("0-0"),
                max_bytes,
                probe,
            )
            .await;
        if attempt == retries {
            return result;
        }
        let (status, retry_after) = match &result {
            Ok(resp) if matches!(resp.status, 408 | 429 | 500..) => (
                resp.status,
                resp.headers
                    .get("retry-after")
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0),
            ),
            Err(DrillError::Retryable(_)) => (0, 0),
            _ => return result,
        };
        if retry_after > 30 {
            return result;
        }
        client.rotate_edge_ip(edge);
        let delay = (1_u64 << attempt).min(8).max(retry_after);
        attempt += 1;
        eprintln!("HTTP {status}，{delay} 秒后重试（{attempt}/{retries}）");
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }
}

pub(crate) async fn probe_http_source(
    client: &HttpClient,
    url: &str,
    headers: Option<&HashMap<String, String>>,
    retries: usize,
) -> Result<(u64, bool, Option<HttpValidator>)> {
    let resp = get_with_retries(client, url, headers, None, 64 * 1024, retries)
        .await
        .map_err(|e| match e {
            DrillError::Retryable(m) => DrillError::Download(format!("源探测失败：{m}")),
            other => other,
        })?;
    if resp.status == 416
        && resp
            .headers
            .get("content-range")
            .is_some_and(|s| s == "bytes */0")
    {
        return Ok((0, false, None));
    }
    if resp.status != 200 && resp.status != 206 {
        return Err(DrillError::Download(format!(
            "源探测失败：HTTP {}",
            resp.status
        )));
    }
    let validator = HttpValidator::from_headers(&resp.headers);
    if resp.status == 206 {
        if let Some((0, 0, total)) =
            parse_content_range(resp.headers.get("content-range").map(String::as_str))
        {
            if resp.bytes_written == 1 {
                return Ok((total, true, validator));
            }
        }
        return Err(DrillError::Download(
            "源探测失败：HTTP 206 必须返回 bytes 0-0/总大小 和一个字节".to_string(),
        ));
    }
    if let Some(cl_raw) = resp.headers.get("content-length") {
        if cl_raw.len() <= 20 && cl_raw.bytes().all(|b| b.is_ascii_digit()) {
            if let Ok(cl) = cl_raw.parse::<u64>() {
                return Ok((cl, false, validator));
            }
        }
    }
    Err(DrillError::Download(
        "源未返回总大小（Content-Range / Content-Length）".to_string(),
    ))
}

#[allow(clippy::too_many_arguments)]
pub async fn fetch_http_range_part(
    client: &HttpClient,
    url: &str,
    start: u64,
    end: u64,
    count: u64,
    total_size: u64,
    target: &Path,
    headers: Option<&HashMap<String, String>>,
) -> Result<()> {
    let range_str = format!("{start}-{end}");
    let resp = client
        .request(
            url,
            Method::GET,
            None,
            Some(target),
            headers,
            Some(&range_str),
            count,
            false,
        )
        .await?;
    if resp.status == 206 {
        let expected_cr = format!("bytes {start}-{end}/{total_size}");
        if resp.headers.get("content-range").map(String::as_str) != Some(expected_cr.as_str()) {
            return Err(DrillError::Download(
                "响应 Content-Range 与请求分片不符".to_string(),
            ));
        }
        return Ok(());
    }
    if matches!(resp.status, 408 | 429 | 500..) {
        return Err(DrillError::Retryable(format!(
            "分块传输临时失败（HTTP {}）",
            resp.status
        )));
    }
    Err(DrillError::Download(format!(
        "分块传输失败（HTTP {}）；保留 checkpoint",
        resp.status
    )))
}

#[allow(clippy::too_many_arguments)]
pub async fn fetch_http_range_to_offset(
    client: &HttpClient,
    url: &str,
    start: u64,
    end: u64,
    count: u64,
    total_size: u64,
    target: &Path,
    target_offset: u64,
    headers: Option<&HashMap<String, String>>,
    written_out: Option<&AtomicU64>,
    on_bytes: Option<&(dyn Fn(u64) + Send + Sync)>,
) -> Result<()> {
    let range_str = format!("{start}-{end}");
    let expected_cr = format!("bytes {start}-{end}/{total_size}");
    client
        .request_to_offset(
            url,
            Method::GET,
            target,
            target_offset,
            headers,
            Some(&range_str),
            Some(206),
            Some(&expected_cr),
            count,
            written_out,
            on_bytes,
        )
        .await?;
    Ok(())
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let mut f = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

pub fn sha256_file_range(path: &Path, offset: u64, count: u64) -> Result<String> {
    let mut f = File::open(path)?;
    f.seek(SeekFrom::Start(offset))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    let mut remaining = count;
    while remaining > 0 {
        let to_read = (buf.len() as u64).min(remaining) as usize;
        let n = f.read(&mut buf[..to_read])?;
        if n == 0 {
            return Err(DrillError::Download(format!(
                "读取分块校验数据提前结束（offset={offset}, 剩余 {remaining}）"
            )));
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(hex::encode(hasher.finalize()))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartRecord {
    bytes: u64,
    sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartialRecord {
    written: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointState {
    version: u32,
    #[serde(default)]
    requires_sha256: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    storage: Option<String>,
    identity: serde_json::Value,
    size: u64,
    chunk_bytes: u64,
    completed: HashMap<String, PartRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    partial: Option<HashMap<String, PartialRecord>>,
}

impl CheckpointState {
    fn validate_records(&self, total_parts: usize, storage: &str) -> Result<()> {
        if !matches!(storage, "direct" | "parts") {
            return Err(DrillError::Download("checkpoint 存储模式无效".to_string()));
        }
        let length = |key: &str| {
            key.parse::<usize>()
                .ok()
                .filter(|&i| i < total_parts && i.to_string() == key)
                .map(|i| {
                    self.chunk_bytes
                        .min(self.size - i as u64 * self.chunk_bytes)
                })
                .ok_or_else(|| DrillError::Download("checkpoint 分块索引无效".to_string()))
        };
        for (key, rec) in &self.completed {
            if rec.bytes != length(key)?
                || rec.sha256.len() != 64
                || !rec
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            {
                return Err(DrillError::Download(format!(
                    "checkpoint 已完成分块 {key} 的长度或摘要无效"
                )));
            }
        }
        if let Some(partial) = &self.partial {
            for (key, rec) in partial {
                if storage != "direct"
                    || self.completed.contains_key(key)
                    || rec.written == 0
                    || rec.written >= length(key)?
                {
                    return Err(DrillError::Download(format!(
                        "checkpoint 分块 {key} 的续传偏移无效"
                    )));
                }
            }
        }
        Ok(())
    }
}

/// A unique sibling of the final output. Only remove files we created ourselves.
pub(crate) struct PendingFile(pub(crate) PathBuf);

impl PendingFile {
    pub(crate) fn new(dest: &Path, role: &str) -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = dest
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| DrillError::Download("无效输出文件名".to_string()))?;
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = dest.with_file_name(format!(".{name}.{role}-{}-{id}", std::process::id()));
            match options.open(&path) {
                Ok(_) => return Ok(Self(path)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(windows)]
fn publish_exclusive(source: &Path, dest: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::MoveFileW;
    fn wide(path: &Path) -> std::io::Result<Vec<u16>> {
        let mut buf: Vec<_> = path.as_os_str().encode_wide().collect();
        if buf.contains(&0) {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        buf.push(0);
        Ok(buf)
    }
    let src = wide(source)?;
    let dst = wide(dest)?;
    // SAFETY: both UTF-16 paths are NUL-terminated and live through the call.
    // MoveFileW never replaces an existing destination, including on exFAT.
    if unsafe { MoveFileW(src.as_ptr(), dst.as_ptr()) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(windows))]
fn publish_exclusive(source: &Path, dest: &Path) -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use rustix::fs::{renameat_with, RenameFlags, CWD};
        use rustix::io::Errno;
        match renameat_with(CWD, source, CWD, dest, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(()),
            Err(Errno::NOSYS | Errno::INVAL | Errno::OPNOTSUPP) => {}
            Err(err) => return Err(err.into()),
        }
    }
    // Legacy filesystems: the caller unlinks the temporary name after success.
    std::fs::hard_link(source, dest)
}

pub(crate) fn reject_checkpoint_for_fallback(dest: &Path) -> Result<()> {
    let name = dest.file_name().unwrap_or_default().to_string_lossy();
    let folder = dest.with_file_name(format!(".{name}.drill-parts"));
    if folder.is_symlink() || folder.try_exists()? {
        return Err(DrillError::Download(
            "目标已有分块断点，本次传输无法接续。请恢复原分块方式或使用新输出路径".into(),
        ));
    }
    Ok(())
}

pub(crate) fn publish_file(source: &Path, dest: &Path) -> Result<()> {
    crate::cli::check_interrupt()?;
    publish_exclusive(source, dest).map_err(|e| {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            DrillError::Download(format!("目标已存在，拒绝覆盖: {}", dest.display()))
        } else {
            DrillError::Download(format!(
                "无法安全交付文件（需要原子无覆盖重命名或硬链接）: {e}"
            ))
        }
    })
}

fn replace_file(src: &Path, dst: &Path) -> std::io::Result<()> {
    // On Windows a reader can temporarily deny replacement. Never unlink the
    // last valid checkpoint to work around a failed rename.
    #[cfg(windows)]
    for delay in [20, 50] {
        match std::fs::rename(src, dst) {
            Err(e) if matches!(e.raw_os_error(), Some(5 | 32 | 33)) => {
                std::thread::sleep(Duration::from_millis(delay));
            }
            result => return result,
        }
    }
    std::fs::rename(src, dst)
}

pub fn choose_adaptive_chunk_mib(total_size: u64, concurrency: usize) -> usize {
    const MIB: u64 = 1024 * 1024;
    if total_size <= 8 * MIB {
        return 8;
    }
    let slots = concurrency.clamp(1, 16) as u64;
    for tier in [128u64, 64, 32, 16, 8, 4] {
        if total_size >= tier * slots * MIB {
            return if total_size >= 16 * MIB {
                tier.max(8) as usize
            } else {
                tier as usize
            };
        }
    }
    4
}

pub fn detect_existing_checkpoint_chunk_mib(output: &Path, total_size: u64) -> Option<usize> {
    let dest = if output.is_absolute() {
        output.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(output)
    };
    let dest_name = dest.file_name()?.to_str()?;
    let parent = dest.parent()?;
    let folder = parent.join(format!(".{dest_name}.drill-parts"));
    if let Ok(meta) = std::fs::symlink_metadata(&folder) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return None;
        }
    } else {
        return None;
    }
    let manifest_path = folder.join("state.json");
    if let Ok(meta) = std::fs::symlink_metadata(&manifest_path) {
        if meta.file_type().is_symlink() || !meta.is_file() {
            return None;
        }
    } else {
        return None;
    }
    let text = std::fs::read_to_string(&manifest_path).ok()?;
    let st: CheckpointState = serde_json::from_str(&text).ok()?;
    if st.version != 1 || st.size != total_size {
        return None;
    }
    const MIB: u64 = 1024 * 1024;
    if st.chunk_bytes > 0 && st.chunk_bytes.is_multiple_of(MIB) {
        let chunk_mib = (st.chunk_bytes / MIB) as usize;
        if (1..=2048).contains(&chunk_mib) {
            return Some(chunk_mib);
        }
    }
    None
}

pub fn resolve_chunk_mib(
    output: &Path,
    total_size: u64,
    concurrency: usize,
    requested_chunk_mib: Option<usize>,
) -> (usize, &'static str) {
    if let Some(fixed) = requested_chunk_mib {
        return (fixed, "fixed");
    }
    if let Some(existing) = detect_existing_checkpoint_chunk_mib(output, total_size) {
        return (existing, "auto");
    }
    (choose_adaptive_chunk_mib(total_size, concurrency), "auto")
}

fn save_state_atomic(path: &Path, state: &CheckpointState) -> Result<()> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(DrillError::Download(
                "checkpoint 文件不得为软链接".to_string(),
            ));
        }
    }
    let body = serde_json::to_string_pretty(state)
        .map_err(|e| DrillError::Download(format!("checkpoint 序列化失败: {e}")))?;
    let tmp = PendingFile::new(path, "checkpoint")?;
    std::fs::write(&tmp.0, body)?;
    replace_file(&tmp.0, path)?;
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct DownloadTimings {
    pub prepare_seconds: f64,
    pub download_seconds: f64,
    pub source_recheck_seconds: f64,
    pub merge_verify_seconds: f64,
    pub cleanup_seconds: f64,
}

#[derive(Debug, Serialize)]
pub struct DownloadReport {
    pub output: String,
    pub bytes: u64,
    #[serde(rename = "size_MB")]
    pub size_mb: f64,
    pub sha256: String,
    pub expected_sha256_verified: bool,
    pub seconds_this_run: f64,
    pub concurrency: usize,
    pub chunk_mib: usize,
    pub chunk_mode: String,
    pub storage_mode: String,
    pub new_completed_bytes: u64,
    pub resumed_bytes: u64,
    #[serde(rename = "download_MBps")]
    pub download_mbps: Option<f64>,
    #[serde(rename = "download_MiBps")]
    pub download_mibps: Option<f64>,
    pub timings: DownloadTimings,
}

pub type PartFetchFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
pub type PartFetchFn = Arc<dyn Fn(usize, u64, u64, u64, PathBuf) -> PartFetchFuture + Send + Sync>;

pub type DirectPartFetchFn = Arc<
    dyn Fn(
            usize,
            u64,
            u64,
            u64,
            PathBuf,
            u64,
            Arc<AtomicU64>,
            Arc<dyn Fn(u64) + Send + Sync>,
        ) -> PartFetchFuture
        + Send
        + Sync,
>;

pub type RecheckFuture = Pin<Box<dyn Future<Output = Result<Option<serde_json::Value>>> + Send>>;
pub type RecheckFn = Box<dyn FnOnce() -> RecheckFuture + Send>;
pub type CleanupFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub type CleanupFn = Box<dyn FnOnce() -> CleanupFuture + Send>;
pub type EdgeIpGetter = Arc<dyn Fn() -> Option<IpAddr> + Send + Sync>;
pub type EdgeIpRotator = Arc<dyn Fn(Option<IpAddr>) -> Option<IpAddr> + Send + Sync>;

pub struct ChunkedDownloadOptions {
    pub storage_mode: String,
    pub fetch_part: Option<PartFetchFn>,
    pub fetch_part_direct: Option<DirectPartFetchFn>,
    pub shared_semaphore: Option<Arc<Semaphore>>,
    pub progress_prefix: String,
    pub get_edge_ip: Option<EdgeIpGetter>,
    pub on_retry_rotate: Option<EdgeIpRotator>,
    pub recheck_source: Option<RecheckFn>,
    pub expected_sha256: Option<String>,
    pub on_complete_cleanup: Option<CleanupFn>,
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn round6(v: f64) -> f64 {
    (v * 1_000_000.0).round() / 1_000_000.0
}

fn check_not_symlink(path: &Path, label: &str) -> Result<()> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(DrillError::Download(format!("{label} 不得为软链接")));
        }
    }
    Ok(())
}

fn format_eta(seconds: f64) -> String {
    if !seconds.is_finite() || seconds < 0.0 {
        return "--".to_string();
    }
    let secs = seconds.round() as u64;
    if secs < 60 {
        return format!("{secs}s");
    }
    let (mins, rem_s) = (secs / 60, secs % 60);
    if mins < 60 {
        return format!("{mins}m{rem_s:02}s");
    }
    let (hrs, rem_m) = (mins / 60, mins % 60);
    format!("{hrs}h{rem_m:02}m")
}

struct ProgressTracker {
    total_size: u64,
    total_parts: usize,
    initial_done_bytes: u64,
    live_bytes: AtomicU64,
    done_parts: AtomicUsize,
    enabled: bool,
    started: Instant,
    last_render_ms: AtomicU64,
    line_active: AtomicBool,
    get_edge_ip: Option<EdgeIpGetter>,
}

impl ProgressTracker {
    fn new(
        total_size: u64,
        total_parts: usize,
        initial_done_bytes: u64,
        initial_done_parts: usize,
        enabled: bool,
        get_edge_ip: Option<EdgeIpGetter>,
    ) -> Arc<Self> {
        Arc::new(Self {
            total_size: total_size.max(1),
            total_parts,
            initial_done_bytes,
            live_bytes: AtomicU64::new(0),
            done_parts: AtomicUsize::new(initial_done_parts),
            enabled,
            started: Instant::now(),
            last_render_ms: AtomicU64::new(0),
            line_active: AtomicBool::new(false),
            get_edge_ip,
        })
    }

    fn add_bytes(&self, delta: u64) {
        if delta == 0 {
            return;
        }
        self.live_bytes.fetch_add(delta, Ordering::Relaxed);
        self.maybe_render(false);
    }

    fn sub_bytes(&self, delta: u64) {
        if delta == 0 {
            return;
        }
        let _ = self
            .live_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(delta))
            });
    }

    fn set_done_parts(&self, done_parts: usize, done_bytes: u64) {
        self.done_parts.store(done_parts, Ordering::Relaxed);
        let target_live = done_bytes.saturating_sub(self.initial_done_bytes);
        let cur = self.live_bytes.load(Ordering::Relaxed);
        if target_live > cur {
            self.live_bytes.store(target_live, Ordering::Relaxed);
        }
        if self.enabled {
            self.render(false);
        }
    }

    fn maybe_render(&self, force: bool) {
        if !self.enabled {
            return;
        }
        let now_ms = self.started.elapsed().as_millis() as u64;
        if !force {
            let prev = self.last_render_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(prev) < 200 {
                return;
            }
            if self
                .last_render_ms
                .compare_exchange(prev, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
            {
                return;
            }
        } else {
            self.last_render_ms.store(now_ms, Ordering::Relaxed);
        }
        self.render(false);
    }

    fn clear_line(&self) {
        if self.enabled && self.line_active.swap(false, Ordering::AcqRel) {
            let mut err = std::io::stderr();
            let _ = write!(err, "\r\x1b[2K");
            let _ = err.flush();
        }
    }

    fn finish(&self) {
        if self.enabled {
            self.render(true);
            let mut err = std::io::stderr();
            let _ = writeln!(err);
            let _ = err.flush();
            self.line_active.store(false, Ordering::Release);
        }
    }

    fn render(&self, final_frame: bool) {
        let live = self.live_bytes.load(Ordering::Relaxed);
        let done = (self.initial_done_bytes + live).min(self.total_size);
        let frac = (done as f64) / (self.total_size as f64);
        let pct = frac * 100.0;
        let bar_w = 20usize;
        let filled = (frac * bar_w as f64).round() as usize;
        let bar = if filled >= bar_w {
            "=".repeat(bar_w)
        } else if filled > 0 {
            format!("{}>{}", "=".repeat(filled - 1), " ".repeat(bar_w - filled))
        } else {
            " ".repeat(bar_w)
        };
        let elapsed = self.started.elapsed().as_secs_f64().max(0.001);
        let rate_bps = (live as f64) / elapsed;
        let rate_mibps = rate_bps / 1_048_576.0;
        let eta = if final_frame {
            "0s".to_string()
        } else if rate_bps > 1.0 {
            format_eta((self.total_size.saturating_sub(done) as f64) / rate_bps)
        } else {
            "--".to_string()
        };
        let ip_seg = self
            .get_edge_ip
            .as_ref()
            .and_then(|f| f())
            .map(|ip| format!(" | IP {ip}"))
            .unwrap_or_default();
        let dp = self.done_parts.load(Ordering::Relaxed);
        let mut err = std::io::stderr();
        let _ = write!(
            err,
            "\r\x1b[2K[{bar}] {pct:5.1}% | {:.1}/{:.1} MiB | {rate_mibps:.1} MiB/s | ETA {eta} | {dp}/{} parts{ip_seg}",
            (done as f64) / 1_048_576.0,
            (self.total_size as f64) / 1_048_576.0,
            self.total_parts,
        );
        let _ = err.flush();
        self.line_active.store(true, Ordering::Release);
    }
}

fn preallocate_file(path: &Path, total_size: u64) -> Result<()> {
    check_not_symlink(path, "暂存数据文件")?;
    let mut opts = OpenOptions::new();
    opts.create_new(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let f = opts.open(path)?;
    f.set_len(total_size)?;
    f.sync_data()?;
    Ok(())
}

fn copy_pending_to_offset(
    pending: &Path,
    data_path: &Path,
    offset: u64,
    expected: u64,
) -> Result<()> {
    let meta = std::fs::metadata(pending)?;
    if meta.len() != expected {
        return Err(DrillError::Download(format!(
            "分块落盘字节数不符（期望 {expected}）"
        )));
    }
    let mut src = File::open(pending)?;
    let mut dst = OpenOptions::new().read(true).write(true).open(data_path)?;
    dst.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = src.read(&mut buf)?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n])?;
    }
    dst.flush()?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn run_chunked_download(
    output: &Path,
    total_size: u64,
    identity: serde_json::Value,
    fetch_part: PartFetchFn,
    chunk_mib: usize,
    chunk_mode: &str,
    concurrency: usize,
    retries: usize,
    recheck_source: Option<RecheckFn>,
    expected_sha256: Option<&str>,
    on_complete_cleanup: Option<CleanupFn>,
) -> Result<DownloadReport> {
    run_chunked_download_with_options(
        output,
        total_size,
        identity,
        chunk_mib,
        chunk_mode,
        concurrency,
        retries,
        ChunkedDownloadOptions {
            storage_mode: "auto".to_string(),
            fetch_part: Some(fetch_part),
            fetch_part_direct: None,
            shared_semaphore: None,
            progress_prefix: String::new(),
            get_edge_ip: None,
            on_retry_rotate: None,
            recheck_source,
            expected_sha256: expected_sha256.map(str::to_string),
            on_complete_cleanup,
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_chunked_download_with_options(
    output: &Path,
    total_size: u64,
    identity: serde_json::Value,
    chunk_mib: usize,
    chunk_mode: &str,
    concurrency: usize,
    retries: usize,
    opts: ChunkedDownloadOptions,
) -> Result<DownloadReport> {
    if total_size == 0 {
        return Err(DrillError::Download("目标文件大小必须大于 0".to_string()));
    }
    if !(1..=2048).contains(&chunk_mib) || !(1..=16).contains(&concurrency) || retries > 5 {
        return Err(DrillError::Download(
            "分块、并发或重试参数超出安全范围".to_string(),
        ));
    }
    if opts.fetch_part.is_none() && opts.fetch_part_direct.is_none() {
        return Err(DrillError::Download("未提供分块拉取函数".to_string()));
    }
    if !matches!(opts.storage_mode.as_str(), "auto" | "direct" | "parts") {
        return Err(DrillError::Download(format!(
            "不支持的 storage_mode: {}",
            opts.storage_mode
        )));
    }

    let op_started = Instant::now();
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

    let chunk_bytes = (chunk_mib as u64) * 1024 * 1024;
    let total_parts = usize::try_from(total_size.div_ceil(chunk_bytes))
        .map_err(|_| DrillError::Download("分块数量超出平台限制".to_string()))?;

    let dest_name = dest
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| DrillError::Download("无效输出文件名".to_string()))?;
    let folder = parent.join(format!(".{dest_name}.drill-parts"));
    check_not_symlink(&folder, "checkpoint 目录")?;
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(&folder) {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        result => result?,
    }
    let folder_meta = std::fs::symlink_metadata(&folder)?;
    if !folder_meta.is_dir() {
        return Err(DrillError::Download(
            "checkpoint 路径必须为目录".to_string(),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if folder_meta.mode() & 0o077 != 0
            || folder_meta.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(DrillError::Download(
                "checkpoint 目录必须归当前用户所有且权限为 700".to_string(),
            ));
        }
    }

    let lock_path = folder.join("lock");
    check_not_symlink(&lock_path, "lock 文件")?;
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    lock_file
        .try_lock_exclusive()
        .map_err(|_| DrillError::Download("同一目标已有下载进程".to_string()))?;
    if std::fs::symlink_metadata(&dest).is_ok() {
        return Err(DrillError::Download(format!(
            "目标已存在，拒绝覆盖: {}",
            dest.display()
        )));
    }

    let manifest_path = folder.join("state.json");
    check_not_symlink(&manifest_path, "checkpoint state.json")?;
    let (mut initial_state, eff_storage) = if manifest_path.exists() {
        let text = std::fs::read_to_string(&manifest_path)?;
        let mut st: CheckpointState = serde_json::from_str(&text)
            .map_err(|_| DrillError::Download("checkpoint state.json 解析失败".to_string()))?;
        if st.requires_sha256 && opts.expected_sha256.is_none() {
            return Err(DrillError::Download(
                "该断点要求校验整文件 SHA-256，请提供 --expected-sha256 或原清单".to_string(),
            ));
        }
        let mut legacy = identity.clone();
        let legacy_match = legacy
            .as_object_mut()
            .and_then(|m| m.remove("http_validator"))
            .is_some()
            && st.identity == legacy;
        if legacy_match {
            if st.completed.is_empty() && st.partial.as_ref().is_none_or(|p| p.is_empty()) {
                st.identity = identity.clone();
            } else if opts.expected_sha256.is_none() {
                return Err(DrillError::Download(
                    "旧断点未记录源版本，请提供 --expected-sha256 或使用新输出路径".to_string(),
                ));
            }
        }
        if st.version != 1
            || (st.identity != identity && !legacy_match)
            || st.size != total_size
            || st.chunk_bytes != chunk_bytes
        {
            return Err(DrillError::Download(
                "源元数据或分块参数已变化，拒绝接管旧 checkpoint；请使用新输出路径".to_string(),
            ));
        }
        let existing_storage = st.storage.clone().unwrap_or_else(|| "parts".to_string());
        st.validate_records(total_parts, &existing_storage)?;
        if opts.storage_mode != "auto" && existing_storage != opts.storage_mode {
            return Err(DrillError::Download(format!(
                "旧 checkpoint 存储模式为 {existing_storage}，与请求的 {} 不符；请使用 --storage-mode auto",
                opts.storage_mode
            )));
        }
        if opts.expected_sha256.is_some() && !st.requires_sha256 {
            st.requires_sha256 = true;
            save_state_atomic(&manifest_path, &st)?;
        }
        (st, existing_storage)
    } else {
        let entries: HashSet<String> = std::fs::read_dir(&folder)?
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().into_string().ok())
            .collect();
        let mut expected = HashSet::new();
        expected.insert("lock".to_string());
        if entries != expected {
            return Err(DrillError::Download(
                "checkpoint 目录包含未知文件，拒绝接管".to_string(),
            ));
        }
        let chosen = if opts.storage_mode == "auto" {
            "direct".to_string()
        } else {
            opts.storage_mode.clone()
        };
        let st = CheckpointState {
            version: 1,
            requires_sha256: opts.expected_sha256.is_some(),
            storage: if chosen == "direct" {
                Some("direct".to_string())
            } else {
                None
            },
            identity: identity.clone(),
            size: total_size,
            chunk_bytes,
            completed: HashMap::new(),
            partial: if chosen == "direct" {
                Some(HashMap::new())
            } else {
                None
            },
        };
        save_state_atomic(&manifest_path, &st)?;
        (st, chosen)
    };

    let data_path = folder.join("data.downloading");
    if eff_storage == "direct" {
        if initial_state.partial.is_none() {
            initial_state.partial = Some(HashMap::new());
        }
        check_not_symlink(&data_path, "暂存数据文件")?;
        if data_path.exists() {
            let meta = std::fs::metadata(&data_path)?;
            if !meta.is_file() || meta.len() != total_size {
                return Err(DrillError::Download(
                    "data.downloading 大小与源元数据不符，拒绝接管".to_string(),
                ));
            }
        } else {
            if !initial_state.completed.is_empty()
                || initial_state
                    .partial
                    .as_ref()
                    .is_some_and(|p| !p.is_empty())
            {
                initial_state.completed.clear();
                initial_state.partial = Some(HashMap::new());
                save_state_atomic(&manifest_path, &initial_state)?;
            }
            preallocate_file(&data_path, total_size)?;
        }
        let partial = initial_state
            .partial
            .as_mut()
            .expect("direct checkpoint has partial");
        let mut invalid = Vec::new();
        for (key, rec) in partial.iter() {
            let start = key.parse::<u64>().expect("validated index") * chunk_bytes;
            let valid = match (&rec.sha256, &opts.fetch_part_direct) {
                (Some(expected), Some(_)) => {
                    let path = data_path.clone();
                    let written = rec.written;
                    let actual = tokio::task::spawn_blocking(move || {
                        sha256_file_range(&path, start, written)
                    })
                    .await
                    .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??;
                    actual == *expected
                }
                _ => false,
            };
            if !valid {
                invalid.push(key.clone());
            }
        }
        if !invalid.is_empty() {
            for key in &invalid {
                partial.remove(key);
            }
            save_state_atomic(&manifest_path, &initial_state)?;
            eprintln!(
                "{}{} 个块内断点缺少有效摘要，将从块首重传",
                opts.progress_prefix,
                invalid.len()
            );
        }
    } else {
        initial_state.completed.retain(|key, rec| {
            let idx = key.parse::<usize>().expect("validated index");
            std::fs::symlink_metadata(folder.join(format!("{idx:06}.part")))
                .is_ok_and(|m| m.is_file() && m.len() == rec.bytes)
        });
    }

    let initial_done_parts = initial_state.completed.len();
    let mut initial_done_bytes: u64 = initial_state.completed.values().map(|r| r.bytes).sum();
    if eff_storage == "direct" {
        if let Some(pmap) = &initial_state.partial {
            for (k, v) in pmap {
                if !initial_state.completed.contains_key(k) {
                    initial_done_bytes += v.written;
                }
            }
        }
    }

    let tty_progress = std::io::stderr().is_terminal() && opts.progress_prefix.is_empty();
    let tracker = ProgressTracker::new(
        total_size,
        total_parts,
        initial_done_bytes,
        initial_done_parts,
        tty_progress,
        opts.get_edge_ip.clone(),
    );

    let state = Arc::new(Mutex::new(initial_state));
    let new_completed_bytes = Arc::new(AtomicU64::new(0));
    let sem = opts
        .shared_semaphore
        .clone()
        .unwrap_or_else(|| Arc::new(Semaphore::new(concurrency)));
    let transfer_started = Instant::now();
    let is_direct = eff_storage == "direct";

    let mut join_set: JoinSet<Result<()>> = JoinSet::new();
    let stopped = Arc::new(AtomicBool::new(false));
    for idx in 0..total_parts {
        if join_set.len() == concurrency {
            finish_chunk(&mut join_set, &stopped, &tracker).await?;
        }
        if crate::cli::interrupted() {
            stopped.store(true, Ordering::Release);
            break;
        }
        let p_start = idx as u64 * chunk_bytes;
        let count = chunk_bytes.min(total_size - p_start);
        let p_end = p_start + (count - 1);
        let stopped = stopped.clone();
        let folder = folder.clone();
        let data_path = data_path.clone();
        let manifest_path = manifest_path.clone();
        let state = state.clone();
        let new_completed_bytes = new_completed_bytes.clone();
        let sem = sem.clone();
        let fetch_part = opts.fetch_part.clone();
        let fetch_part_direct = opts.fetch_part_direct.clone();
        let progress_prefix = opts.progress_prefix.clone();
        let get_edge_ip = opts.get_edge_ip.clone();
        let on_retry_rotate = opts.on_retry_rotate.clone();
        let tracker = tracker.clone();

        join_set.spawn(async move {
            let final_path = folder.join(format!("{idx:06}.part"));
            let pending_path = folder.join(format!("{idx:06}.pending"));
            if !is_direct {
                check_not_symlink(&final_path, "分块文件")?;
                check_not_symlink(&pending_path, "分块临时文件")?;
            }

            let mut resume_offset: u64 = {
                let guard = state.lock().await;
                if is_direct {
                    if let Some(rec) = guard.completed.get(&idx.to_string()) {
                        if rec.bytes == count {
                            return Ok(());
                        }
                    }
                    guard
                        .partial
                        .as_ref()
                        .and_then(|m| m.get(&idx.to_string()))
                        .map(|r| if r.written < count { r.written } else { 0 })
                        .unwrap_or(0)
                } else {
                    if guard.completed.contains_key(&idx.to_string()) {
                        if let Ok(meta) = std::fs::metadata(&final_path) {
                            if meta.is_file() && meta.len() == count {
                                return Ok(());
                            }
                        }
                    }
                    0
                }
            };

            let resumed_at_start = resume_offset;
            let _permit = sem
                .acquire_owned()
                .await
                .map_err(|_| DrillError::Download("并发调度已取消".to_string()))?;

            for attempt in 0..=retries {
                if stopped.load(Ordering::Acquire) || crate::cli::interrupted() {
                    return Ok(());
                }
                let attempt_ip = get_edge_ip.as_ref().and_then(|f| f());
                let attempt_written = Arc::new(AtomicU64::new(0));
                let attempt_streamed = Arc::new(AtomicU64::new(0));
                let tracker_cb = tracker.clone();
                let streamed_cb = attempt_streamed.clone();
                let on_bytes: Arc<dyn Fn(u64) + Send + Sync> = Arc::new(move |n: u64| {
                    streamed_cb.fetch_add(n, Ordering::Relaxed);
                    tracker_cb.add_bytes(n);
                });

                let res = if is_direct {
                    if let Some(fpd) = &fetch_part_direct {
                        let req_start = p_start + resume_offset;
                        let req_count = count - resume_offset;
                        fpd(
                            idx,
                            req_start,
                            p_end,
                            req_count,
                            data_path.clone(),
                            req_start,
                            attempt_written.clone(),
                            on_bytes,
                        )
                        .await
                    } else {
                        let fp = fetch_part.as_ref().expect("checked");
                        let _ = std::fs::remove_file(&pending_path);
                        let r = fp(idx, p_start, p_end, count, pending_path.clone()).await;
                        if r.is_ok() {
                            copy_pending_to_offset(&pending_path, &data_path, p_start, count)?;
                            on_bytes(count);
                        }
                        let _ = std::fs::remove_file(&pending_path);
                        r
                    }
                } else {
                    let _ = std::fs::remove_file(&pending_path);
                    if let Some(fp) = &fetch_part {
                        fp(idx, p_start, p_end, count, pending_path.clone()).await
                    } else {
                        let fpd = fetch_part_direct.as_ref().expect("checked");
                        {
                            let f = File::create(&pending_path)?;
                            f.set_len(count)?;
                        }
                        fpd(
                            idx,
                            p_start,
                            p_end,
                            count,
                            pending_path.clone(),
                            0,
                            attempt_written.clone(),
                            on_bytes,
                        )
                        .await
                    }
                };

                match res {
                    Ok(()) => break,
                    Err(DrillError::Retryable(msg)) => {
                        let w_bytes = attempt_written.load(Ordering::Acquire);
                        let s_bytes = attempt_streamed.load(Ordering::Relaxed);
                        if is_direct && w_bytes > 0 && w_bytes < count - resume_offset {
                            resume_offset += w_bytes;
                            let path = data_path.clone();
                            let digest = tokio::task::spawn_blocking(move ||
                                sha256_file_range(&path, p_start, resume_offset)
                            ).await.map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??;
                            let mut guard = state.lock().await;
                            guard
                                .partial
                                .get_or_insert_with(HashMap::new)
                                .insert(idx.to_string(), PartialRecord {
                                    written: resume_offset,
                                    sha256: Some(digest),
                                });
                            save_state_atomic(&manifest_path, &guard)?;
                            if s_bytes > w_bytes {
                                tracker.sub_bytes(s_bytes - w_bytes);
                            }
                        } else if s_bytes > 0 {
                            tracker.sub_bytes(s_bytes);
                        }

                        let rotated_to = if attempt < retries {
                            on_retry_rotate.as_ref().and_then(|f| f(attempt_ip))
                        } else {
                            None
                        };

                        if attempt == retries || crate::cli::interrupted() {
                            return Err(DrillError::Download(msg));
                        }
                        tracker.clear_line();
                        let rot_note = rotated_to
                            .map(|ip| format!("，已切换边缘 IP -> {ip}"))
                            .unwrap_or_default();
                        let resume_note = if is_direct && resume_offset > 0 {
                            format!("（保留块内进度 {} KiB）", resume_offset / 1024)
                        } else {
                            String::new()
                        };
                        eprintln!(
                            "{progress_prefix}分块 {}/{} 重试（{}/{}）{resume_note}{rot_note}: {}",
                            idx + 1,
                            total_parts,
                            attempt + 1,
                            retries,
                            msg
                        );
                        let backoff = if rotated_to.is_some() {
                            1
                        } else {
                            (1u64 << (attempt + 1)).min(8)
                        };
                        tokio::time::sleep(Duration::from_secs(backoff)).await;
                    }
                    Err(other) => return Err(other),
                }
            }

            let part_sha = if is_direct {
                let d_path = data_path.clone();
                tokio::task::spawn_blocking(move || sha256_file_range(&d_path, p_start, count))
                    .await
                    .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??
            } else {
                let pending_meta = std::fs::metadata(&pending_path).map_err(|_| {
                    DrillError::Download(format!("分块 {idx} 落盘文件缺失"))
                })?;
                if pending_meta.len() != count {
                    return Err(DrillError::Download(format!(
                        "分块 {idx} 落盘字节数不符（期望 {count}）"
                    )));
                }
                let sha_path = pending_path.clone();
                let sha = tokio::task::spawn_blocking(move || sha256_file(&sha_path))
                    .await
                    .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??;
                replace_file(&pending_path, &final_path)?;
                sha
            };

            let (done_parts, new_now) = {
                let mut guard = state.lock().await;
                guard.completed.insert(
                    idx.to_string(),
                    PartRecord {
                        bytes: count,
                        sha256: part_sha,
                    },
                );
                if is_direct {
                    if let Some(pmap) = guard.partial.as_mut() {
                        pmap.remove(&idx.to_string());
                    }
                }
                save_state_atomic(&manifest_path, &guard)?;
                let added = count - resumed_at_start;
                let now = new_completed_bytes.fetch_add(added, Ordering::Relaxed) + added;
                (guard.completed.len(), now)
            };
            let done_bytes = initial_done_bytes + new_now;
            tracker.set_done_parts(done_parts, done_bytes);
            if !tty_progress {
                let pct = (done_bytes as f64 / total_size as f64) * 100.0;
                let elapsed = transfer_started.elapsed().as_secs_f64().max(0.001);
                let rate_mibps = (new_now as f64) / 1_048_576.0 / elapsed;
                eprintln!(
                    "{progress_prefix}完成分块 {done_parts}/{total_parts} ({pct:.1}%, {done_mib:.1}/{total_mib:.1} MiB, {rate_mibps:.1} MiB/s)",
                    done_mib = (done_bytes as f64) / 1_048_576.0,
                    total_mib = (total_size as f64) / 1_048_576.0,
                );
            }
            Ok(())
        });
    }

    while !join_set.is_empty() {
        finish_chunk(&mut join_set, &stopped, &tracker).await?;
    }

    crate::cli::check_interrupt()?;
    tracker.finish();
    let transfer_finished = Instant::now();
    if let Some(recheck) = opts.recheck_source {
        if let Some(after) = recheck().await? {
            if after != identity {
                return Err(DrillError::Download(
                    "下载前后源元数据发生变化，保留 checkpoint 并拒绝交付".to_string(),
                ));
            }
        }
    }
    let recheck_finished = Instant::now();

    let state_snapshot = state.lock().await.clone();
    let expected_sha_owned = opts.expected_sha256.clone();
    let dest_for_merge = dest.clone();

    let (actual_sha, bad_part_idx) = if is_direct {
        let data_for_verify = data_path.clone();
        tokio::task::spawn_blocking(move || -> Result<(String, Option<String>)> {
            check_not_symlink(&data_for_verify, "暂存数据文件")?;
            let meta = std::fs::metadata(&data_for_verify)?;
            if meta.len() != total_size {
                return Err(DrillError::Download(
                    "data.downloading 大小与源总大小不符".to_string(),
                ));
            }
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&data_for_verify)?;
            let mut full_hash = Sha256::new();
            let mut buf = vec![0u8; 1024 * 1024];

            for i in 0..total_parts {
                let p_start = i as u64 * chunk_bytes;
                let count = chunk_bytes.min(total_size - p_start);
                f.seek(SeekFrom::Start(p_start))?;
                let mut part_hash = Sha256::new();
                let mut remaining = count;
                while remaining > 0 {
                    let to_read = (buf.len() as u64).min(remaining) as usize;
                    let n = f.read(&mut buf[..to_read])?;
                    if n == 0 {
                        return Err(DrillError::Download(format!("分块 {i} 校验读取提前结束")));
                    }
                    part_hash.update(&buf[..n]);
                    full_hash.update(&buf[..n]);
                    remaining -= n as u64;
                }
                let expected_part_sha = state_snapshot
                    .completed
                    .get(&i.to_string())
                    .map(|r| r.sha256.as_str())
                    .unwrap_or("");
                if hex::encode(part_hash.finalize()) != expected_part_sha {
                    return Ok((String::new(), Some(i.to_string())));
                }
            }
            f.flush()?;
            f.sync_all()?;
            drop(f);

            let actual_sha = hex::encode(full_hash.finalize());
            if let Some(exp) = &expected_sha_owned {
                if !actual_sha.eq_ignore_ascii_case(exp) {
                    return Err(DrillError::Download(format!(
                        "整文件 SHA-256 校验失败: 期望 {exp}，实际 {actual_sha}"
                    )));
                }
            }
            publish_file(&data_for_verify, &dest_for_merge)?;
            Ok((actual_sha, None))
        })
        .await
        .map_err(|e| DrillError::Download(format!("校验线程异常: {e}")))??
    } else {
        let assembly = PendingFile::new(&dest, "assembling")?;
        let folder_for_merge = folder.clone();

        let merge_res: Result<(String, Option<String>)> = tokio::task::spawn_blocking(move || {
            let assembly_for_merge = &assembly.0;
            let mut full_hash = Sha256::new();
            let mut out_file = OpenOptions::new().write(true).open(assembly_for_merge)?;
            let mut buf = vec![0u8; 1024 * 1024];

            for i in 0..total_parts {
                let part_path = folder_for_merge.join(format!("{i:06}.part"));
                check_not_symlink(&part_path, "分块文件")?;
                let mut part_hash = Sha256::new();
                let mut part_file = File::open(&part_path)?;
                loop {
                    let n = part_file.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    part_hash.update(&buf[..n]);
                    full_hash.update(&buf[..n]);
                    out_file.write_all(&buf[..n])?;
                }
                let expected_part_sha = state_snapshot
                    .completed
                    .get(&i.to_string())
                    .map(|r| r.sha256.as_str())
                    .unwrap_or("");
                if hex::encode(part_hash.finalize()) != expected_part_sha {
                    return Ok((String::new(), Some(i.to_string())));
                }
            }
            out_file.flush()?;
            out_file.sync_all()?;
            drop(out_file);

            let actual_size = std::fs::metadata(assembly_for_merge)?.len();
            if actual_size != total_size {
                return Err(DrillError::Download(
                    "合并文件字节数与源总大小不符".to_string(),
                ));
            }
            let actual_sha = hex::encode(full_hash.finalize());
            if let Some(exp) = &expected_sha_owned {
                if !actual_sha.eq_ignore_ascii_case(exp) {
                    return Err(DrillError::Download(format!(
                        "整文件 SHA-256 校验失败: 期望 {exp}，实际 {actual_sha}"
                    )));
                }
            }
            publish_file(assembly_for_merge, &dest_for_merge)?;
            Ok((actual_sha, None))
        })
        .await
        .map_err(|e| DrillError::Download(format!("合并线程异常: {e}")))?;

        merge_res?
    };

    if let Some(bad_idx) = bad_part_idx {
        let mut guard = state.lock().await;
        guard.completed.remove(&bad_idx);
        if let Some(pmap) = guard.partial.as_mut() {
            pmap.remove(&bad_idx);
        }
        save_state_atomic(&manifest_path, &guard)?;
        return Err(DrillError::Download(format!(
            "分块 {bad_idx} 摘要校验失败，已重置该块记录"
        )));
    }

    let merge_finished = Instant::now();
    if let Some(cleanup) = opts.on_complete_cleanup {
        cleanup().await;
    }
    if is_direct {
        let _ = std::fs::remove_file(&data_path);
    }
    if !is_direct {
        for i in 0..total_parts {
            let _ = std::fs::remove_file(folder.join(format!("{i:06}.part")));
        }
    }
    let _ = std::fs::remove_file(&manifest_path);
    drop(lock_file);
    let _ = std::fs::remove_file(&lock_path);
    let _ = std::fs::remove_dir(&folder);

    let finished = Instant::now();
    let new_bytes = new_completed_bytes.load(Ordering::Relaxed);
    let transfer_secs = transfer_finished
        .duration_since(transfer_started)
        .as_secs_f64();
    let mbps = if new_bytes > 0 && transfer_secs > 0.0 {
        Some(round3((new_bytes as f64) / 1_000_000.0 / transfer_secs))
    } else {
        None
    };
    let mibps = if new_bytes > 0 && transfer_secs > 0.0 {
        Some(round3((new_bytes as f64) / 1_048_576.0 / transfer_secs))
    } else {
        None
    };

    Ok(DownloadReport {
        output: dest.display().to_string(),
        bytes: total_size,
        size_mb: round6((total_size as f64) / 1_000_000.0),
        sha256: actual_sha,
        expected_sha256_verified: opts.expected_sha256.is_some(),
        seconds_this_run: round3(finished.duration_since(op_started).as_secs_f64()),
        concurrency,
        chunk_mib,
        chunk_mode: chunk_mode.to_string(),
        storage_mode: eff_storage,
        new_completed_bytes: new_bytes,
        resumed_bytes: total_size.saturating_sub(new_bytes),
        download_mbps: mbps,
        download_mibps: mibps,
        timings: DownloadTimings {
            prepare_seconds: round3(transfer_started.duration_since(op_started).as_secs_f64()),
            download_seconds: round3(transfer_secs),
            source_recheck_seconds: round3(
                recheck_finished
                    .duration_since(transfer_finished)
                    .as_secs_f64(),
            ),
            merge_verify_seconds: round3(
                merge_finished
                    .duration_since(recheck_finished)
                    .as_secs_f64(),
            ),
            cleanup_seconds: round3(finished.duration_since(merge_finished).as_secs_f64()),
        },
    })
}

async fn finish_chunk(
    tasks: &mut JoinSet<Result<()>>,
    stopped: &AtomicBool,
    tracker: &ProgressTracker,
) -> Result<()> {
    let error = match tasks.join_next().await {
        Some(Ok(Err(e))) => e,
        Some(Err(e)) => DrillError::Download(format!("下载任务异常终止: {e}")),
        _ => return Ok(()),
    };
    // Let in-flight writes, checkpoints and R2 DELETEs finish while the output is locked.
    stopped.store(true, Ordering::Release);
    while tasks.join_next().await.is_some() {}
    tracker.clear_line();
    Err(error)
}
