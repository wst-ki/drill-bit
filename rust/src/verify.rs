//! Offline verification of stage manifests and saved pull reports.
use std::collections::HashSet;
use std::path::Path;

use serde::Serialize;
use serde_json::{json, Value};

use crate::client::sha256_file;
use crate::config::expand_tilde;
use crate::error::{DrillError, Result};
use crate::source::{infer_output_name, output_name_key, validate_output_name, validate_sha256};

#[derive(Serialize)]
struct Entry {
    output_name: String,
    expected_size: Option<u64>,
    expected_sha256: Option<String>,
    size: Option<u64>,
    sha256: Option<String>,
    status: &'static str,
    ok: bool,
}

fn array(value: &Value) -> Result<&Vec<Value>> {
    value.as_array().ok_or_else(|| {
        DrillError::Source(
            "清单 items 或 pull 报告的 completed、skipped、failed 必须是列表".to_string(),
        )
    })
}

fn parse_items(doc: &Value) -> Result<(Vec<Entry>, u64)> {
    let report = doc.get("completed").is_some();
    let single = doc.get("output").is_some() && doc.get("bytes").is_some();
    let mut source_failures = match doc.get("incomplete_count") {
        None => 0,
        Some(value) => value
            .as_u64()
            .ok_or_else(|| DrillError::Source("incomplete_count 必须是非负整数".to_string()))?,
    };
    let rows: Vec<&Value> = if report {
        source_failures = source_failures
            .checked_add(array(&doc["failed"])?.len() as u64)
            .ok_or_else(|| DrillError::Source("失败条目数超出范围".to_string()))?;
        array(&doc["completed"])?
            .iter()
            .chain(array(&doc["skipped"])?)
            .collect()
    } else if single {
        vec![doc]
    } else {
        array(doc.get("items").unwrap_or(doc))?.iter().collect()
    };
    if rows.is_empty() && source_failures == 0 {
        return Err(DrillError::Source(
            "校验清单必须包含非空 items 列表".to_string(),
        ));
    }

    let mut seen = HashSet::new();
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        let name = if report || single {
            let raw = row["output"]
                .as_str()
                .ok_or_else(|| DrillError::Source("pull 报告缺少 output".to_string()))?;
            // Only use the final component of a path from another machine.
            raw.rsplit(['/', '\\']).next().unwrap_or("").to_string()
        } else if let Some(raw) = ["output_name", "output"]
            .iter()
            .map(|k| &row[*k])
            .find(|v| !v.is_null())
        {
            raw.as_str()
                .ok_or_else(|| DrillError::Source("output_name 必须为字符串".to_string()))?
                .to_string()
        } else {
            let source = ["staged_path", "url", "source_url"]
                .iter()
                .filter_map(|k| row[*k].as_str())
                .find(|s| !s.is_empty())
                .ok_or_else(|| {
                    DrillError::Source("校验清单条目缺少 output_name 或来源".to_string())
                })?;
            infer_output_name(source)?
        };
        let output_name = validate_output_name(name)?;
        if !seen.insert(output_name_key(&output_name)) {
            return Err(DrillError::Source(format!(
                "校验清单存在重复输出文件名: {output_name}"
            )));
        }
        let raw_size = &row[if report || single { "bytes" } else { "size" }];
        let expected_size =
            if raw_size.is_null() {
                None
            } else {
                Some(raw_size.as_u64().ok_or_else(|| {
                    DrillError::Source("清单条目的 size 必须是非负整数".to_string())
                })?)
            };
        let expected_sha256 = if row["sha256"].is_null() {
            None
        } else {
            Some(validate_sha256(row["sha256"].as_str().unwrap_or(""))?)
        };
        entries.push(Entry {
            output_name,
            expected_size,
            expected_sha256,
            size: None,
            sha256: None,
            status: "pending",
            ok: false,
        });
    }
    Ok((entries, source_failures))
}

fn check_file(path: &Path, entry: &mut Entry, require_sha256: bool) -> &'static str {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => meta,
        Ok(_) => return "not-file",
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return "missing",
        Err(_) => return "read-error",
    };
    entry.size = Some(meta.len());
    if entry.expected_size.is_some_and(|s| s != meta.len()) {
        return "size-mismatch";
    }
    if let Some(expected) = &entry.expected_sha256 {
        let Ok(actual) = sha256_file(path) else {
            return "read-error";
        };
        let matches = &actual == expected;
        entry.sha256 = Some(actual);
        if matches {
            "ok"
        } else {
            "sha256-mismatch"
        }
    } else if require_sha256 {
        "missing-sha256"
    } else if entry.expected_size.is_none() {
        "no-expectation"
    } else {
        "ok"
    }
}

pub fn verify_manifest(path: &Path, out_dir: &Path, require_sha256: bool) -> Result<Value> {
    let text = std::fs::read_to_string(expand_tilde(path))?;
    let doc: Value = serde_json::from_str(text.trim_start_matches('\u{feff}')).map_err(|_| {
        DrillError::Source("离线校验需要 JSON 清单或 pull 输出的 JSON 报告".to_string())
    })?;
    let (mut items, source_failures) = parse_items(&doc)?;
    let root = expand_tilde(out_dir);
    if !root.is_dir() {
        return Err(DrillError::Source(format!(
            "校验目录不存在: {}",
            root.display()
        )));
    }
    let mut passed = 0usize;
    for item in &mut items {
        item.status = check_file(&root.join(&item.output_name), item, require_sha256);
        item.ok = item.status == "ok";
        passed += usize::from(item.ok);
    }
    Ok(json!({
        "ok": passed == items.len() && source_failures == 0,
        "checked": items.len(),
        "passed": passed,
        "failed": items.len() - passed,
        "source_failures": source_failures,
        "items": items,
    }))
}
