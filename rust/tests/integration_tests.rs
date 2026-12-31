use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use drill_bit::cli::{run as cli_run, Cli};
use drill_bit::client::{
    choose_adaptive_chunk_mib, resolve_chunk_mib, run_chunked_download,
    run_chunked_download_with_options, ChunkedDownloadOptions, DirectPartFetchFn, HttpClient,
    PartFetchFn,
};
use drill_bit::config::ChunkSizeSetting;
use drill_bit::doctor::{run_doctor, DoctorOptions};
use drill_bit::edge::{
    probe_edge_candidates, probe_edge_candidates_with_speed, select_best_edge_ip,
};
use drill_bit::manifest::{write_manifest, StageManifest, StagedItem};
use drill_bit::relays::colab_rclone::ColabRcloneRelay;
use drill_bit::source::{is_rclone_remote_path, load_targets};
use drill_bit::error::DrillError;
use drill_bit::relays::cf_proxy::CfProxyRelay;
use drill_bit::relays::cf_r2::CfR2Relay;
use drill_bit::relays::direct::DirectRelay;
use drill_bit::relays::openlist::OpenListRelay;
use drill_bit::source::{SourceTarget, TargetKind};
use serde_json::json;
use sha2::{Digest, Sha256};

fn sha256_hex(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    hex::encode(h.finalize())
}

fn spawn_http_server<F>(handler: F) -> String
where
    F: Fn(&str, &str, &HashMap<String, String>, &[u8], &mut std::net::TcpStream) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let handler = handler.clone();
            thread::spawn(move || {
                let mut s = stream;
                let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                loop {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let header_end;
                    loop {
                        match s.read(&mut tmp) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                buf.extend_from_slice(&tmp[..n]);
                                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                    header_end = pos + 4;
                                    break;
                                }
                            }
                        }
                    }
                    let head = String::from_utf8_lossy(&buf[..header_end - 4]);
                    let mut lines = head.lines();
                    let first = lines.next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or("GET").to_string();
                    let path = parts.next().unwrap_or("/").to_string();
                    let mut headers = HashMap::new();
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    let content_len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let mut body = buf[header_end..].to_vec();
                    while body.len() < content_len {
                        match s.read(&mut tmp) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => body.extend_from_slice(&tmp[..n]),
                        }
                    }
                    body.truncate(content_len);
                    handler(&method, &path, &headers, &body, &mut s);
                    if headers.get("connection").map(String::as_str) == Some("close") {
                        break;
                    }
                }
            });
        }
    });
    format!("http://127.0.0.1:{}", addr.port())
}

fn write_http_resp(
    stream: &mut std::net::TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &[(&str, String)],
    body: &[u8],
) {
    let mut head = format!("HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\n", body.len());
    for (k, v) in extra_headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

#[tokio::test]
async fn test_direct_chunked_and_non_range() {
    let mut payload = Vec::new();
    while payload.len() < 2 * 1024 * 1024 + 9876 {
        payload.extend_from_slice(b"DRILL_RUST_BAND_DATA_");
    }
    payload.truncate(2 * 1024 * 1024 + 9876);
    let expected_sha = sha256_hex(&payload);
    let data_arc = Arc::new(payload);

    let base = spawn_http_server(move |_method, path, headers, _body, stream| {
        if path.starts_with("/ranged") {
            if let Some(rng) = headers.get("range") {
                let spec = rng.strip_prefix("bytes=").unwrap();
                let (s, e) = spec.split_once('-').unwrap();
                let start: usize = s.parse().unwrap();
                let end: usize = e.parse::<usize>().unwrap().min(data_arc.len() - 1);
                let slice = &data_arc[start..=end];
                write_http_resp(
                    stream,
                    206,
                    "Partial Content",
                    &[(
                        "Content-Range",
                        format!("bytes {start}-{end}/{}", data_arc.len()),
                    )],
                    slice,
                );
                return;
            }
        }
        write_http_resp(stream, 200, "OK", &[], &data_arc);
    });

    let tmp = std::env::temp_dir().join(format!("drill-rust-t1-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    let client = HttpClient::new(None, 10, 1024, 5, None, true, true).unwrap();
    let relay = DirectRelay { http: client };

    let out1 = tmp.join("ranged.tif");
    let r1 = relay
        .pull(
            &SourceTarget {
                kind: TargetKind::Http,
                source: format!("{base}/ranged.tif"),
                output_name: None,
                expected_size: None,
                expected_sha256: Some(expected_sha.clone()),
                headers: HashMap::new(),
            },
            &out1,
            Some(1),
            3,
            1,
        )
        .await
        .unwrap();
    assert_eq!(r1.sha256, expected_sha);

    let out2 = tmp.join("single.bin");
    let r2 = relay
        .pull(
            &SourceTarget {
                kind: TargetKind::Http,
                source: format!("{base}/plain.bin"),
                output_name: None,
                expected_size: None,
                expected_sha256: Some(expected_sha.clone()),
                headers: HashMap::new(),
            },
            &out2,
            Some(1),
            2,
            1,
        )
        .await
        .unwrap();
    assert_eq!(r2.sha256, expected_sha);

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_low_speed_stall_guard() {
    let base = spawn_http_server(|_m, _p, _h, _b, stream| {
        let head = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-1023/1024\r\nContent-Length: 1024\r\n\r\n";
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.flush();
        thread::sleep(Duration::from_secs(3));
    });

    let client = HttpClient::new(None, 10, 1024, 1, None, true, true).unwrap();
    let started = Instant::now();
    let res = client
        .request(
            &format!("{base}/stall"),
            reqwest::Method::GET,
            None,
            None,
            None,
            Some("0-1023"),
            1024,
            false,
        )
        .await;
    let elapsed = started.elapsed();
    assert!(matches!(res, Err(DrillError::Retryable(_))));
    assert!(elapsed < Duration::from_millis(2500));
}

#[tokio::test]
async fn test_resume_from_checkpoint() {
    let payload = [vec![b'A'; 1024 * 1024], vec![b'B'; 512 * 1024]].concat();
    let expected_sha = sha256_hex(&payload);
    let payload_arc = Arc::new(payload);
    let calls: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));

    let tmp = std::env::temp_dir().join(format!("drill-rust-resume-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let out = tmp.join("resumable.tif");
    let identity = json!({"url": "https://example.org/resumable.tif", "size": payload_arc.len()});

    let p1 = payload_arc.clone();
    let c1 = calls.clone();
    let fetch: PartFetchFn = Arc::new(move |idx, start, end, _count, target| {
        let p = p1.clone();
        let c = c1.clone();
        Box::pin(async move {
            let count_idx = {
                let mut g = c.lock().unwrap();
                g.push(idx);
                g.iter().filter(|&&x| x == 1).count()
            };
            if idx == 1 && count_idx == 1 {
                return Err(DrillError::Download("simulated break".to_string()));
            }
            std::fs::write(&target, &p[start as usize..=end as usize])?;
            Ok(())
        })
    });

    let first = run_chunked_download(
        &out,
        payload_arc.len() as u64,
        identity.clone(),
        fetch.clone(),
        1,
        "fixed",
        1,
        0,
        None,
        None,
        None,
    )
    .await;
    assert!(first.is_err());

    let second = run_chunked_download(
        &out,
        payload_arc.len() as u64,
        identity,
        fetch,
        1,
        "fixed",
        1,
        0,
        None,
        Some(&expected_sha),
        None,
    )
    .await
    .unwrap();
    assert_eq!(second.sha256, expected_sha);
    assert_eq!(second.resumed_bytes, 1024 * 1024);
    assert_eq!(
        calls.lock().unwrap().iter().filter(|&&x| x == 0).count(),
        1
    );
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_cf_r2_sliding_window_and_cf_proxy_and_openlist() {
    let mut payload = Vec::new();
    while payload.len() < 3 * 1024 * 1024 + 123_456 {
        payload.extend_from_slice(b"CF_R2_TRANSIT_TILE_");
    }
    payload.truncate(3 * 1024 * 1024 + 123_456);
    let expected_sha = sha256_hex(&payload);
    let payload_arc = Arc::new(payload);

    let r2_store: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let max_inflight = Arc::new(Mutex::new(0usize));
    let deleted_parts = Arc::new(Mutex::new(0usize));
    let deleted_jobs = Arc::new(Mutex::new(0usize));

    let p_clone = payload_arc.clone();
    let store_c = r2_store.clone();
    let max_c = max_inflight.clone();
    let del_p_c = deleted_parts.clone();
    let del_j_c = deleted_jobs.clone();

    let worker_base = spawn_http_server(move |method, path, headers, body, stream| {
        if headers.get("authorization").map(String::as_str) != Some("Bearer tok-123") {
            write_http_resp(stream, 401, "Unauthorized", &[], b"{}");
            return;
        }
        if method == "POST" && path == "/transfer" {
            let v: serde_json::Value = serde_json::from_slice(body).unwrap();
            let mb = v["chunk_size_mb"].as_u64().unwrap_or(128);
            let res = json!({
                "job_id": "job1",
                "url": v["url"],
                "size": p_clone.len(),
                "ranged": true,
                "chunk_size": mb * 1024 * 1024,
                "parts": 4
            });
            write_http_resp(
                stream,
                200,
                "OK",
                &[("Content-Type", "application/json".to_string())],
                res.to_string().as_bytes(),
            );
            return;
        }
        if path.starts_with("/transfer/job1/part/") {
            let part_idx: usize = path.rsplit('/').next().unwrap().parse().unwrap();
            let key = format!("job1/{part_idx:06}");
            if method == "POST" {
                let start = part_idx * 1024 * 1024;
                let end = (start + 1024 * 1024).min(p_clone.len()) - 1;
                let chunk = p_clone[start..=end].to_vec();
                let mut g = store_c.lock().unwrap();
                g.insert(key, chunk);
                let mut mg = max_c.lock().unwrap();
                *mg = (*mg).max(g.len());
                write_http_resp(stream, 200, "OK", &[], b"{\"stored\":true}");
                return;
            }
            if method == "GET" {
                let chunk = store_c.lock().unwrap().get(&key).cloned();
                if let Some(c) = chunk {
                    write_http_resp(stream, 200, "OK", &[], &c);
                } else {
                    write_http_resp(stream, 404, "Not Found", &[], b"{}");
                }
                return;
            }
            if method == "DELETE" {
                if store_c.lock().unwrap().remove(&key).is_some() {
                    *del_p_c.lock().unwrap() += 1;
                }
                write_http_resp(stream, 200, "OK", &[], b"{\"deleted\":true}");
                return;
            }
        }
        if method == "DELETE" && path == "/transfer/job1" {
            *del_j_c.lock().unwrap() += 1;
            write_http_resp(stream, 200, "OK", &[], b"{\"deleted\":0}");
            return;
        }
        if method == "GET" && path.starts_with("/proxy") {
            let rng = headers.get("range").unwrap();
            let spec = rng.strip_prefix("bytes=").unwrap();
            let (s, e) = spec.split_once('-').unwrap();
            let start: usize = s.parse().unwrap();
            let end: usize = e.parse::<usize>().unwrap().min(p_clone.len() - 1);
            write_http_resp(
                stream,
                206,
                "Partial Content",
                &[(
                    "Content-Range",
                    format!("bytes {start}-{end}/{}", p_clone.len()),
                )],
                &p_clone[start..=end],
            );
            return;
        }
        write_http_resp(stream, 404, "Not Found", &[], b"{}");
    });

    let tmp = std::env::temp_dir().join(format!("drill-rust-relays-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    let client = HttpClient::new(None, 10, 1024, 5, None, true, true).unwrap();
    let r2_relay = CfR2Relay::new(
        client.clone(),
        &worker_base,
        "tok-123",
        2.0 / 1024.0, // 2 MiB window
        true,
    )
    .unwrap();
    let out_r2 = tmp.join("r2.tif");
    let r2_rep = r2_relay
        .pull(
            &SourceTarget {
                kind: TargetKind::Http,
                source: "https://example.org/r2.tif".to_string(),
                output_name: None,
                expected_size: None,
                expected_sha256: Some(expected_sha.clone()),
                headers: HashMap::new(),
            },
            &out_r2,
            Some(1),
            4,
            1,
        )
        .await
        .unwrap();
    assert_eq!(r2_rep.sha256, expected_sha);
    assert!(r2_store.lock().unwrap().is_empty());
    assert_eq!(*deleted_parts.lock().unwrap(), 4);
    assert_eq!(*deleted_jobs.lock().unwrap(), 1);
    assert!(*max_inflight.lock().unwrap() <= 2);

    let proxy_relay = CfProxyRelay::new(client.clone(), &worker_base, "tok-123", true).unwrap();
    let out_proxy = tmp.join("proxy.tif");
    let p_rep = proxy_relay
        .pull(
            &SourceTarget {
                kind: TargetKind::Http,
                source: "https://example.org/proxy.tif".to_string(),
                output_name: None,
                expected_size: None,
                expected_sha256: Some(expected_sha.clone()),
                headers: HashMap::new(),
            },
            &out_proxy,
            Some(1),
            2,
            1,
        )
        .await
        .unwrap();
    assert_eq!(p_rep.sha256, expected_sha);

    // Mock OpenList server
    let p_ol = payload_arc.clone();
    let ol_base = spawn_http_server(move |method, path, headers, _body, stream| {
        if method == "POST" && path == "/api/auth/login" {
            write_http_resp(
                stream,
                200,
                "OK",
                &[],
                b"{\"code\":200,\"data\":{\"token\":\"ol-tok\"}}",
            );
            return;
        }
        if method == "POST" && path == "/api/fs/get" {
            let body = json!({
                "code": 200,
                "data": {
                    "name": "scene.tif",
                    "size": p_ol.len(),
                    "is_dir": false,
                    "modified": "2026-12-16T00:00:00Z",
                    "raw_url": "/p/onedrive/scene.tif?sign=abc"
                }
            });
            write_http_resp(stream, 200, "OK", &[], body.to_string().as_bytes());
            return;
        }
        if method == "GET" && path == "/p/onedrive/scene.tif?sign=abc" {
            let rng = headers.get("range").unwrap();
            let spec = rng.strip_prefix("bytes=").unwrap();
            let (s, e) = spec.split_once('-').unwrap();
            let start: usize = s.parse().unwrap();
            let end: usize = e.parse::<usize>().unwrap().min(p_ol.len() - 1);
            write_http_resp(
                stream,
                206,
                "Partial Content",
                &[(
                    "Content-Range",
                    format!("bytes {start}-{end}/{}", p_ol.len()),
                )],
                &p_ol[start..=end],
            );
            return;
        }
        write_http_resp(stream, 404, "Not Found", &[], b"{}");
    });

    let ol_no_redir = HttpClient::new(None, 10, 1024, 5, None, true, false).unwrap();
    let ol_relay = OpenListRelay::connect(
        client,
        ol_no_redir,
        &ol_base,
        "admin",
        Some("pw"),
        None,
        "",
        true,
    )
    .await
    .unwrap();
    let out_ol = tmp.join("ol.tif");
    let ol_rep = ol_relay
        .pull(
            &SourceTarget {
                kind: TargetKind::OpenList,
                source: "/onedrive/scene.tif".to_string(),
                output_name: None,
                expected_size: None,
                expected_sha256: Some(expected_sha.clone()),
                headers: HashMap::new(),
            },
            &out_ol,
            Some(1),
            2,
            1,
        )
        .await
        .unwrap();
    assert_eq!(ol_rep.sha256, expected_sha);

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_edge_rejects_403_and_selects_200() {
    let base = spawn_http_server(|_m, path, _h, _b, stream| {
        if path == "/blocked" {
            write_http_resp(stream, 403, "Forbidden", &[], b"blocked");
        } else {
            write_http_resp(stream, 200, "OK", &[], b"{\"ok\":true}");
        }
    });
    let port: u16 = base.rsplit(':').next().unwrap().parse().unwrap();
    let url = format!("http://localhost:{port}");

    let ranked_403 = probe_edge_candidates(
        &url,
        vec!["127.0.0.1".to_string()],
        "/blocked",
        2,
        None,
        true,
    )
    .await
    .unwrap();
    assert!(!ranked_403[0].ok);
    assert_eq!(ranked_403[0].status, 403);

    let (best, ranked) = select_best_edge_ip(
        &url,
        &["240.0.0.1".to_string(), "127.0.0.1".to_string()],
        None,
        "/health",
        1,
        None,
        true,
    )
    .await
    .unwrap();
    assert_eq!(best, "127.0.0.1");
    assert!(ranked[0].ok);
}

#[tokio::test]
async fn test_adaptive_chunk_sizing_and_resume() {
    const MIB: u64 = 1024 * 1024;
    assert_eq!(choose_adaptive_chunk_mib(2 * MIB, 4), 8);
    assert_eq!(choose_adaptive_chunk_mib(8 * MIB, 4), 8);
    assert_eq!(choose_adaptive_chunk_mib(10 * MIB, 4), 4);
    assert_eq!(choose_adaptive_chunk_mib(20 * MIB, 4), 8);
    assert_eq!(choose_adaptive_chunk_mib(152 * MIB, 4), 32);
    assert_eq!(choose_adaptive_chunk_mib(512 * MIB, 4), 128);
    assert_eq!(choose_adaptive_chunk_mib(500 * MIB, 8), 32);
    assert_eq!(choose_adaptive_chunk_mib(2048 * MIB, 8), 128);

    assert_eq!("auto".parse::<ChunkSizeSetting>().unwrap(), ChunkSizeSetting::Auto);
    assert_eq!("64".parse::<ChunkSizeSetting>().unwrap(), ChunkSizeSetting::Fixed(64));

    let payload = [vec![b'X'; 1024 * 1024], vec![b'Y'; 1024 * 1024], vec![b'Z'; 512 * 1024]].concat();
    let expected_sha = sha256_hex(&payload);
    let payload_arc = Arc::new(payload);
    let calls: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));

    let tmp = std::env::temp_dir().join(format!("drill-rust-autoresume-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let out = tmp.join("auto_resume.tif");
    let identity = json!({"url": "https://example.org/auto_resume.tif", "size": payload_arc.len()});

    let p1 = payload_arc.clone();
    let c1 = calls.clone();
    let fetch: PartFetchFn = Arc::new(move |idx, start, end, _count, target| {
        let p = p1.clone();
        let c = c1.clone();
        Box::pin(async move {
            let cnt = {
                let mut g = c.lock().unwrap();
                g.push(idx);
                g.iter().filter(|&&x| x == 2).count()
            };
            if idx == 2 && cnt == 1 {
                return Err(DrillError::Download("break part 2".to_string()));
            }
            std::fs::write(&target, &p[start as usize..=end as usize])?;
            Ok(())
        })
    });

    let first = run_chunked_download(
        &out,
        payload_arc.len() as u64,
        identity.clone(),
        fetch.clone(),
        1,
        "fixed",
        1,
        0,
        None,
        None,
        None,
    )
    .await;
    assert!(first.is_err());

    let (eff_chunk, mode) = resolve_chunk_mib(&out, payload_arc.len() as u64, 4, None);
    assert_eq!(eff_chunk, 1);
    assert_eq!(mode, "auto");

    let second = run_chunked_download(
        &out,
        payload_arc.len() as u64,
        identity,
        fetch,
        eff_chunk,
        mode,
        1,
        0,
        None,
        Some(&expected_sha),
        None,
    )
    .await
    .unwrap();
    assert_eq!(second.sha256, expected_sha);
    assert_eq!(second.chunk_mib, 1);
    assert_eq!(second.chunk_mode, "auto");
    assert_eq!(second.resumed_bytes, 2 * 1024 * 1024);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_edge_throughput_probe_and_404_fallback() {
    let base_ok = spawn_http_server(|_m, path, headers, _b, stream| {
        if path.starts_with("/health") {
            write_http_resp(stream, 200, "OK", &[], b"{\"ok\":true,\"probe_endpoint\":\"/probe\"}");
            return;
        }
        if path.starts_with("/probe") {
            if headers.get("authorization").map(String::as_str) != Some("Bearer tok-probe") {
                write_http_resp(stream, 401, "Unauthorized", &[], b"{}");
                return;
            }
            let data = vec![b'D'; 128 * 1024];
            write_http_resp(stream, 200, "OK", &[], &data);
            return;
        }
        write_http_resp(stream, 404, "Not Found", &[], b"{}");
    });
    let port_ok: u16 = base_ok.rsplit(':').next().unwrap().parse().unwrap();
    let url_ok = format!("http://localhost:{port_ok}");

    let mut hdrs = HashMap::new();
    hdrs.insert("Authorization".to_string(), "Bearer tok-probe".to_string());
    let ranked = probe_edge_candidates_with_speed(
        &url_ok,
        vec!["127.0.0.1".to_string()],
        "/health",
        2,
        None,
        true,
        Some("/probe"),
        Some(&hdrs),
        128 * 1024,
        3,
        4,
    )
    .await
    .unwrap();
    assert!(ranked[0].ok);
    assert!(ranked[0].throughput_mibps.unwrap_or(0.0) > 0.0);
    assert_eq!(ranked[0].speed_bytes, Some(128 * 1024));

    let base_404 = spawn_http_server(|_m, path, _h, _b, stream| {
        if path == "/health" {
            write_http_resp(stream, 200, "OK", &[], b"{\"ok\":true}");
        } else {
            write_http_resp(stream, 404, "Not Found", &[], b"{}");
        }
    });
    let port_404: u16 = base_404.rsplit(':').next().unwrap().parse().unwrap();
    let url_404 = format!("http://localhost:{port_404}");
    let ranked_404 = probe_edge_candidates_with_speed(
        &url_404,
        vec!["127.0.0.1".to_string()],
        "/health",
        2,
        None,
        true,
        Some("/probe"),
        Some(&hdrs),
        128 * 1024,
        3,
        4,
    )
    .await
    .unwrap();
    assert!(ranked_404[0].ok);
    assert!(ranked_404[0].throughput_mibps.is_none());
}

#[tokio::test]
async fn test_doctor_offline_worker_and_auth() {
    let base = spawn_http_server(|_m, path, headers, _b, stream| {
        if path == "/health" {
            write_http_resp(
                stream,
                200,
                "OK",
                &[("Content-Type", "application/json".to_string())],
                b"{\"ok\":true,\"r2_enabled\":false,\"probe_endpoint\":\"/probe\"}",
            );
            return;
        }
        if path.starts_with("/probe") {
            if headers.get("authorization").map(String::as_str) != Some("Bearer doc-secret") {
                write_http_resp(stream, 401, "Unauthorized", &[], b"{}");
                return;
            }
            write_http_resp(stream, 200, "OK", &[], &vec![b'D'; 65536]);
            return;
        }
        write_http_resp(stream, 404, "Not Found", &[], b"{}");
    });
    let port: u16 = base.rsplit(':').next().unwrap().parse().unwrap();
    let url = format!("http://localhost:{port}");
    let candidates = vec!["127.0.0.1".to_string()];

    let (rep_ok, code_ok) = run_doctor(DoctorOptions {
        worker_url: Some(&url),
        cf_token: Some("doc-secret"),
        cf_token_env: "DRILL_CF_TOKEN",
        openlist_url: None,
        target: "https://example.org/scene.tif",
        skip_direct: true,
        candidates: &candidates,
        candidates_file: None,
        speed_bytes: 65536,
        speed_top_k: 3,
        timeout: 2,
        ca_file: None,
        allow_http: true,
    })
    .await
    .unwrap();
    assert_eq!(code_ok, 0);
    assert_eq!(rep_ok["worker"]["auth_ok"], true);
    assert_eq!(rep_ok["worker"]["selection_mode"], "throughput");
    assert_eq!(rep_ok["recommendation"]["relay"], "cf-proxy");
    assert!(!rep_ok.to_string().contains("doc-secret"));

    let (rep_bad, code_bad) = run_doctor(DoctorOptions {
        worker_url: Some(&url),
        cf_token: Some("wrong-secret"),
        cf_token_env: "DRILL_CF_TOKEN",
        openlist_url: None,
        target: "https://example.org/scene.tif",
        skip_direct: true,
        candidates: &candidates,
        candidates_file: None,
        speed_bytes: 0,
        speed_top_k: 3,
        timeout: 2,
        ca_file: None,
        allow_http: true,
    })
    .await
    .unwrap();
    assert_eq!(code_bad, 1);
    assert_eq!(rep_bad["worker"]["auth_ok"], false);
    assert!(!rep_bad.to_string().contains("wrong-secret"));
}

#[test]
fn test_rclone_target_parsing_and_relay_path() {
    assert!(is_rclone_remote_path("onedrive:staging/2026/scene.tif"));
    assert!(!is_rclone_remote_path("C:/data/test/a.tif"));
    assert!(!is_rclone_remote_path("https://example.org/a.tif"));

    let hdrs = HashMap::new();
    let targets = load_targets(Some("onedrive:staging/2026/scene.tif"), None, false, &hdrs).unwrap();
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].kind, TargetKind::Rclone);
    assert_eq!(targets[0].source, "onedrive:staging/2026/scene.tif");
    assert_eq!(targets[0].output_name.as_deref(), Some("scene.tif"));

    assert!(load_targets(Some("C:/data/test/a.tif"), None, false, &hdrs).is_err());

    let tmp = std::env::temp_dir().join(format!("drill-rust-rclone-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let manifest = StageManifest::new(
        "rclone".to_string(),
        "onedrive:staging".to_string(),
        vec![StagedItem {
            source_url: "https://example.org/a.tif".to_string(),
            staged_path: "onedrive:staging/sub/a.tif".to_string(),
            output_name: "a.tif".to_string(),
            size: Some(2048),
            sha256: Some("abcd".repeat(16)),
        }],
    );
    let mpath = write_manifest(&tmp.join("staged_manifest.json"), &manifest).unwrap();
    let loaded = load_targets(None, Some(&mpath), false, &hdrs).unwrap();
    assert_eq!(loaded[0].kind, TargetKind::Rclone);
    assert_eq!(loaded[0].source, "onedrive:staging/sub/a.tif");

    let relay = ColabRcloneRelay::new(None).unwrap();
    assert_eq!(
        relay.remote_path(&loaded[0]).unwrap(),
        "onedrive:staging/sub/a.tif"
    );
    assert!(relay
        .remote_path(&SourceTarget {
            kind: TargetKind::Http,
            source: "https://example.org/a.tif".to_string(),
            output_name: None,
            expected_size: None,
            expected_sha256: None,
            headers: HashMap::new(),
        })
        .is_err());
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_legacy_parts_checkpoint_and_direct_resume() {
    let payload = [vec![b'L'; 1024 * 1024], vec![b'M'; 512 * 1024]].concat();
    let expected_sha = sha256_hex(&payload);
    let part0 = payload[..1024 * 1024].to_vec();
    let part0_sha = sha256_hex(&part0);

    let tmp = std::env::temp_dir().join(format!("drill-rust-legacy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    let out = tmp.join("legacy.tif");
    let folder = tmp.join(".legacy.tif.drill-parts");
    std::fs::create_dir_all(&folder).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    std::fs::write(folder.join("000000.part"), &part0).unwrap();
    let identity = json!({"relay": "direct", "url": "https://example.org/legacy.tif", "size": payload.len()});
    let state_json = json!({
        "version": 1,
        "identity": identity,
        "size": payload.len(),
        "chunk_bytes": 1024 * 1024,
        "completed": {
            "0": { "bytes": part0.len(), "sha256": part0_sha }
        }
    });
    std::fs::write(
        folder.join("state.json"),
        serde_json::to_string_pretty(&state_json).unwrap(),
    )
    .unwrap();

    let p_arc = Arc::new(payload);
    let calls: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
    let p_c = p_arc.clone();
    let c_c = calls.clone();
    let fetch: PartFetchFn = Arc::new(move |idx, start, end, _count, target| {
        let p = p_c.clone();
        let c = c_c.clone();
        Box::pin(async move {
            c.lock().unwrap().push(idx);
            std::fs::write(&target, &p[start as usize..=end as usize])?;
            Ok(())
        })
    });

    let rep = run_chunked_download(
        &out,
        p_arc.len() as u64,
        identity,
        fetch,
        1,
        "fixed",
        1,
        0,
        None,
        Some(&expected_sha),
        None,
    )
    .await
    .unwrap();
    assert_eq!(rep.storage_mode, "parts");
    assert_eq!(rep.resumed_bytes, part0.len() as u64);
    assert_eq!(*calls.lock().unwrap(), vec![1]);
    assert_eq!(std::fs::read(&out).unwrap(), *p_arc);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_intra_chunk_range_resume() {
    let payload: Vec<u8> = (0..(1024 * 1024)).map(|i| ((i * 31 + 7) % 256) as u8).collect();
    let expected_sha = sha256_hex(&payload);
    let cut = 400 * 1024usize;
    let p_arc = Arc::new(payload);
    let seen_ranges: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let dropped_once = Arc::new(Mutex::new(false));

    let p_c = p_arc.clone();
    let r_c = seen_ranges.clone();
    let d_c = dropped_once.clone();
    let base = spawn_http_server(move |_method, _path, headers, _body, stream| {
        let rng = headers.get("range").cloned().unwrap_or_default();
        r_c.lock().unwrap().push(rng.clone());
        let spec = rng.strip_prefix("bytes=").unwrap_or("0-0");
        let (s, e) = spec.split_once('-').unwrap();
        let start: usize = s.parse().unwrap();
        let end: usize = e.parse::<usize>().unwrap().min(p_c.len() - 1);
        if start == 0 && end == 0 {
            write_http_resp(
                stream,
                206,
                "Partial Content",
                &[("Content-Range", format!("bytes 0-0/{}", p_c.len()))],
                &p_c[..1],
            );
            return;
        }
        let chunk = &p_c[start..=end];
        let mut should_drop = false;
        {
            let mut g = d_c.lock().unwrap();
            if !*g && start == 0 {
                *g = true;
                should_drop = true;
            }
        }
        if should_drop {
            let head = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                p_c.len(),
                chunk.len()
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&chunk[..cut]);
            let _ = stream.flush();
            let _ = stream.shutdown(std::net::Shutdown::Both);
            return;
        }
        write_http_resp(
            stream,
            206,
            "Partial Content",
            &[("Content-Range", format!("bytes {start}-{end}/{}", p_c.len()))],
            chunk,
        );
    });

    let tmp = std::env::temp_dir().join(format!("drill-rust-intra-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let out = tmp.join("intra.tif");

    let client = HttpClient::new(None, 10, 1024, 5, None, true, true).unwrap();
    let relay = DirectRelay { http: client };
    let rep = relay
        .pull(
            &SourceTarget {
                kind: TargetKind::Http,
                source: format!("{base}/intra.tif"),
                output_name: None,
                expected_size: Some(p_arc.len() as u64),
                expected_sha256: Some(expected_sha.clone()),
                headers: HashMap::new(),
            },
            &out,
            Some(1),
            1,
            2,
        )
        .await
        .unwrap();

    assert_eq!(rep.sha256, expected_sha);
    assert_eq!(rep.storage_mode, "direct");
    assert_eq!(std::fs::read(&out).unwrap(), *p_arc);
    let expected_resumed_range = format!("bytes={cut}-{}", p_arc.len() - 1);
    assert!(
        seen_ranges.lock().unwrap().iter().any(|r| r == &expected_resumed_range),
        "expected resumed range {expected_resumed_range}, got {:?}",
        *seen_ranges.lock().unwrap()
    );
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_edge_failover_rotation_on_retry() {
    let pool = vec![
        "104.18.32.7".to_string(),
        "172.67.68.1".to_string(),
        "141.101.115.1".to_string(),
    ];
    let client = HttpClient::new_with_edge_pool(&pool, 10, 1024, 5, None, true, true).unwrap();
    let ip1: std::net::IpAddr = "104.18.32.7".parse().unwrap();
    let ip2: std::net::IpAddr = "172.67.68.1".parse().unwrap();
    assert_eq!(client.current_edge_ip(), Some(ip1));
    assert_eq!(client.rotate_edge_ip(Some(ip1)), Some(ip2));
    // Stale second report for ip1 must not double-skip.
    assert_eq!(client.rotate_edge_ip(Some(ip1)), None);
    assert_eq!(client.current_edge_ip(), Some(ip2));

    let client2 = HttpClient::new_with_edge_pool(&pool[..2], 10, 1024, 5, None, true, true).unwrap();
    let payload = vec![b'F'; 65536];
    let expected_sha = sha256_hex(&payload);
    let seen_ips: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let c_fetch = client2.clone();
    let p_arc = Arc::new(payload);
    let seen_c = seen_ips.clone();
    let fetch_direct: DirectPartFetchFn = Arc::new(
        move |_idx, start, end, count, data_path, offset, _written, on_bytes| {
            let c = c_fetch.clone();
            let p = p_arc.clone();
            let s = seen_c.clone();
            Box::pin(async move {
                let ip = c.current_edge_ip().unwrap();
                s.lock().unwrap().push(ip.to_string());
                if ip == ip1 {
                    return Err(DrillError::Retryable("stall on ip1".to_string()));
                }
                use std::io::{Seek, SeekFrom};
                let mut f = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&data_path)?;
                f.seek(SeekFrom::Start(offset))?;
                f.write_all(&p[start as usize..=end as usize])?;
                f.flush()?;
                on_bytes(count);
                Ok(())
            })
        },
    );

    let tmp = std::env::temp_dir().join(format!("drill-rust-failover-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let out = tmp.join("failover.bin");
    let c_get = client2.clone();
    let c_rot = client2.clone();
    let rep = run_chunked_download_with_options(
        &out,
        65536,
        json!({"url": "https://example.org/failover.bin", "size": 65536}),
        1,
        "fixed",
        1,
        2,
        ChunkedDownloadOptions {
            storage_mode: "direct".to_string(),
            fetch_part: None,
            fetch_part_direct: Some(fetch_direct),
            shared_semaphore: None,
            progress_prefix: String::new(),
            get_edge_ip: Some(Arc::new(move || c_get.current_edge_ip())),
            on_retry_rotate: Some(Arc::new(move |failed| c_rot.rotate_edge_ip(failed))),
            recheck_source: None,
            expected_sha256: Some(expected_sha.clone()),
            on_complete_cleanup: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(rep.sha256, expected_sha);
    assert_eq!(
        *seen_ips.lock().unwrap(),
        vec!["104.18.32.7".to_string(), "172.67.68.1".to_string()]
    );
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_batch_skip_existing_failed_manifest_and_setup() {
    let f1 = [b"ALPHA_".as_slice(); 10_000].concat();
    let f2 = [b"BETA__".as_slice(); 12_000].concat();
    let sha1 = sha256_hex(&f1);
    let sha2 = sha256_hex(&f2);
    let f1_arc = Arc::new(f1);
    let f2_arc = Arc::new(f2);

    let f1_c = f1_arc.clone();
    let f2_c = f2_arc.clone();
    let base = spawn_http_server(move |_m, path, headers, _b, stream| {
        if path == "/health" {
            write_http_resp(
                stream,
                200,
                "OK",
                &[("Content-Type", "application/json".to_string())],
                b"{\"ok\":true,\"r2_enabled\":false,\"probe_endpoint\":\"/probe\"}",
            );
            return;
        }
        let target_data = match path {
            "/a.tif" => Some(f1_c.as_slice()),
            "/b.tif" => Some(f2_c.as_slice()),
            _ => None,
        };
        let Some(data) = target_data else {
            write_http_resp(stream, 404, "Not Found", &[], b"{}");
            return;
        };
        if let Some(rng) = headers.get("range") {
            let spec = rng.strip_prefix("bytes=").unwrap();
            let (s, e) = spec.split_once('-').unwrap();
            let start: usize = s.parse().unwrap();
            let end: usize = e.parse::<usize>().unwrap().min(data.len() - 1);
            write_http_resp(
                stream,
                206,
                "Partial Content",
                &[("Content-Range", format!("bytes {start}-{end}/{}", data.len()))],
                &data[start..=end],
            );
        } else {
            write_http_resp(stream, 200, "OK", &[], data);
        }
    });

    let tmp = std::env::temp_dir().join(format!("drill-rust-batch-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let out_dir = tmp.join("downloads");
    let manifest_path = tmp.join("batch.json");
    std::fs::write(
        &manifest_path,
        serde_json::to_string_pretty(&json!({
            "items": [
                { "url": format!("{base}/a.tif"), "output_name": "a.tif", "size": f1_arc.len(), "sha256": sha1 },
                { "url": format!("{base}/b.tif"), "output_name": "b.tif", "size": f2_arc.len(), "sha256": sha2 },
                { "url": format!("{base}/missing.tif"), "output_name": "missing.tif" }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    // Test setup --non-interactive writes config.json + transit.token without embedding secret
    let cfg_path = tmp.join("cfg").join("config.json");
    let raw_tok = tmp.join("raw.tok");
    std::fs::write(&raw_tok, "rust-setup-secret\n").unwrap();
    let cli_setup = Cli::try_parse_from([
        "drill",
        "setup",
        "--non-interactive",
        "--output",
        cfg_path.to_str().unwrap(),
        "--relay",
        "cf-proxy",
        "--worker-url",
        &base,
        "--cf-token-file",
        raw_tok.to_str().unwrap(),
        "--no-edge-race",
        "--skip-check",
        "--allow-http",
    ])
    .unwrap();
    assert_eq!(cli_run(cli_setup).await.unwrap(), 0);
    let cfg_text = std::fs::read_to_string(&cfg_path).unwrap();
    assert!(!cfg_text.contains("rust-setup-secret"));
    assert!(tmp.join("cfg").join("transit.token").is_file());

    // Batch run with --file-concurrency 2 --skip-existing --continue-on-error
    let cli_batch = Cli::try_parse_from([
        "drill",
        "pull",
        "--config",
        cfg_path.to_str().unwrap(),
        "--relay",
        "direct",
        "--allow-http",
        "--list",
        manifest_path.to_str().unwrap(),
        "--out-dir",
        out_dir.to_str().unwrap(),
        "--file-concurrency",
        "2",
        "--concurrency",
        "4",
        "--skip-existing",
        "--continue-on-error",
    ])
    .unwrap();
    assert_eq!(cli_run(cli_batch).await.unwrap(), 1);
    assert_eq!(std::fs::read(out_dir.join("a.tif")).unwrap(), *f1_arc);
    assert_eq!(std::fs::read(out_dir.join("b.tif")).unwrap(), *f2_arc);
    let fm_path = out_dir.join("failed_manifest.json");
    assert!(fm_path.is_file());
    let fm_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&fm_path).unwrap()).unwrap();
    assert_eq!(fm_json["items"][0]["output_name"], "missing.tif");

    // Re-run only a.tif with --skip-existing -> exit 0
    let ok_manifest = tmp.join("only_a.json");
    std::fs::write(
        &ok_manifest,
        serde_json::to_string_pretty(&json!({
            "items": [
                { "url": format!("{base}/a.tif"), "output_name": "a.tif", "size": f1_arc.len(), "sha256": sha1 }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let cli_skip = Cli::try_parse_from([
        "drill",
        "pull",
        "--config",
        cfg_path.to_str().unwrap(),
        "--relay",
        "direct",
        "--allow-http",
        "--list",
        ok_manifest.to_str().unwrap(),
        "--out-dir",
        out_dir.to_str().unwrap(),
        "--skip-existing",
    ])
    .unwrap();
    assert_eq!(cli_run(cli_skip).await.unwrap(), 0);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn test_edge_race_banner_routes_to_stderr_pure_json_stdout() {
    let base = spawn_http_server(|_m, path, _h, _b, stream| {
        if path.starts_with("/health") {
            write_http_resp(stream, 200, "OK", &[], b"{\"ok\":true}");
            return;
        }
        if path.starts_with("/probe") {
            write_http_resp(stream, 200, "OK", &[], &vec![b'P'; 64 * 1024]);
            return;
        }
        if path.starts_with("/proxy?") {
            write_http_resp(
                stream,
                206,
                "Partial Content",
                &[("Content-Range", "bytes 0-0/1024".to_string())],
                b"x",
            );
            return;
        }
        write_http_resp(stream, 404, "Not Found", &[], b"{}");
    });
    let port: u16 = base.rsplit(':').next().unwrap().parse().unwrap();
    let worker_url = format!("http://localhost:{port}");

    let tmp = std::env::temp_dir().join(format!("drill-rust-edge-stderr-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let tok = tmp.join("tok");
    std::fs::write(&tok, "dummy-token\n").unwrap();
    let cands = tmp.join("cands.txt");
    std::fs::write(&cands, "127.0.0.1\n").unwrap();

    let bin = env!("CARGO_BIN_EXE_drill");
    let out = std::process::Command::new(bin)
        .env("DRILL_NO_DEFAULT_CONFIG", "1")
        .args([
            "probe",
            "--relay",
            "cf-proxy",
            "--worker-url",
            &worker_url,
            "--cf-token-file",
            tok.to_str().unwrap(),
            "--edge-race",
            "--edge-candidates-file",
            cands.to_str().unwrap(),
            "--edge-speed-bytes",
            "65536",
            "--allow-http",
            "--target",
            "http://example.invalid/sample.bin",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr={stderr} stdout={stdout}");
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout must be pure JSON");
    assert_eq!(parsed["size"], 1024);
    assert!(!stdout.contains("edge-race 选中入口 IP"));
    assert!(stderr.contains("edge-race 选中入口 IP"));
    let _ = std::fs::remove_dir_all(&tmp);
}
