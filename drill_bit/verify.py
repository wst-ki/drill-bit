"""Offline verification of a stage manifest or a saved pull report."""
from __future__ import annotations

import json
import stat
from pathlib import Path

from .client import sha256_file
from .source import SourceError, incomplete_count, infer_output_name, output_name_key, validate_output_name, validate_sha256


def _read_items(path: Path) -> tuple[list[dict], int]:
    try:
        doc = json.loads(path.expanduser().read_text(encoding="utf-8-sig"))
    except ValueError as exc:
        raise SourceError("离线校验需要 JSON 清单或 pull 输出的 JSON 报告") from exc
    report = isinstance(doc, dict) and "completed" in doc
    single = isinstance(doc, dict) and "output" in doc and "bytes" in doc
    source_failures = incomplete_count(doc)
    if report:
        if not all(isinstance(doc.get(key), list) for key in ("completed", "skipped", "failed")):
            raise SourceError("pull 报告的 completed、skipped、failed 必须是列表")
        rows = doc["completed"] + doc["skipped"]
        source_failures += len(doc["failed"])
        if source_failures >= 2**64:
            raise SourceError("失败条目数超出范围")
    elif single:
        rows = [doc]
    else:
        rows = doc.get("items") if isinstance(doc, dict) else doc
    if not isinstance(rows, list) or not (rows or source_failures):
        raise SourceError("校验清单必须包含非空 items 列表")

    seen = set()
    items = []
    for row in rows:
        if not isinstance(row, dict):
            raise SourceError("校验清单条目必须为对象")
        if report or single:
            # Never use the original machine's directory, even for an absolute report path.
            raw = row.get("output")
            if not isinstance(raw, str):
                raise SourceError("pull 报告缺少 output")
            name = raw.replace("\\", "/").rsplit("/", 1)[-1]
            size = row.get("bytes")
        else:
            name = row.get("output_name")
            if name is None:
                name = row.get("output")
            if name is None:
                source = row.get("staged_path") or row.get("url") or row.get("source_url")
                if not isinstance(source, str):
                    raise SourceError("校验清单条目缺少 output_name 或来源")
                name = infer_output_name(source)
            size = row.get("size")
        name = validate_output_name(name)
        key = output_name_key(name)
        if key in seen:
            raise SourceError(f"校验清单存在重复输出文件名: {name}")
        seen.add(key)
        if size is not None and (type(size) is not int or not 0 <= size < 2**64):
            raise SourceError("清单条目的 size 必须是非负整数")
        digest = row.get("sha256")
        if digest is not None:
            digest = validate_sha256(digest)
        items.append({"output_name": name, "expected_size": size, "expected_sha256": digest})
    return items, source_failures


def _check_file(path: Path, item: dict, require_sha256: bool) -> str:
    try:
        meta = path.lstat()
        if not stat.S_ISREG(meta.st_mode):
            return "not-file"
        item["size"] = meta.st_size
        if item["expected_size"] is not None and item["expected_size"] != meta.st_size:
            return "size-mismatch"
        if item["expected_sha256"] is not None:
            item["sha256"] = sha256_file(path)
            return "ok" if item["sha256"] == item["expected_sha256"] else "sha256-mismatch"
        if require_sha256:
            return "missing-sha256"
        return "ok" if item["expected_size"] is not None else "no-expectation"
    except FileNotFoundError:
        return "missing"
    except OSError:
        return "read-error"


def verify_manifest(path: Path, out_dir: Path, *, require_sha256: bool = False) -> dict:
    """Verify local files without contacting a relay or loading authentication data."""
    items, source_failures = _read_items(path)
    root = out_dir.expanduser()
    if not root.is_dir():
        raise SourceError(f"校验目录不存在: {root}")
    passed = 0
    for item in items:
        item.update(size=None, sha256=None)
        item["status"] = _check_file(root / item["output_name"], item, require_sha256)
        item["ok"] = item["status"] == "ok"
        passed += int(item["ok"])
    return {
        "ok": passed == len(items) and source_failures == 0,
        "checked": len(items),
        "passed": passed,
        "failed": len(items) - passed,
        "source_failures": source_failures,
        "items": items,
    }
