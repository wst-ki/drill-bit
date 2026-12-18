#!/usr/bin/env python3
"""Summarize drill-bit ablation JSON reports into shareable Markdown tables."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "benchmarks") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "benchmarks"))

from common import sanitize_text


def _status(flag: Any) -> str:
    return "PASS" if flag else "FAIL"


def _fmt_num(val: Any, suffix: str = "") -> str:
    if val is None:
        return "—"
    return f"{val}{suffix}"


def _render_engine(host: str, data: dict[str, Any]) -> list[str]:
    lines = [f"### Engine ({host} / {data.get('platform', '?')}) — {_status(data.get('all_ok'))}", ""]
    e1 = data.get("E1_storage_mode", {})
    if e1.get("results"):
        lines += [
            f"**E1 Storage Mode ({e1.get('size_mib')} MiB, chunk {e1.get('chunk_mib')} MiB)**",
            "",
            "| Runner | Mode | Peak Disk (MiB) | Peak Ratio | Wall (s) | Download (s) | Merge/Verify (s) | Status |",
            "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |",
        ]
        for r in e1["results"]:
            lines.append(
                f"| `{r['runner']}` | `{r['storage_mode']}` | {_fmt_num(r.get('peak_disk_mib'))} | "
                f"{_fmt_num(r.get('peak_ratio'), 'x')} | {_fmt_num(r.get('wall_seconds'))} | "
                f"{_fmt_num(r.get('download_seconds'))} | {_fmt_num(r.get('merge_verify_seconds'))} | {_status(r.get('ok'))} |"
            )
        lines.append("")

    e2 = data.get("E2_cross_resume", {})
    if e2.get("results"):
        lines += [
            "**E2 Cross-Engine & Legacy v0.2 Resume**",
            "",
            "| Case | Storage Mode | Resumed Bytes | SHA OK | Status |",
            "| :--- | :--- | ---: | :--- | :--- |",
        ]
        for r in e2["results"]:
            lines.append(
                f"| `{r['case']}` | `{r.get('storage_mode')}` | {_fmt_num(r.get('resumed_bytes'))} | "
                f"{_status(r.get('sha_ok'))} | {_status(r.get('ok'))} |"
            )
        lines.append("")

    e3 = data.get("E3_intra_chunk", {})
    if e3.get("results"):
        lines += [
            "**E3 Intra-Chunk Range Resume (40% mid-chunk drop)**",
            "",
            "| Runner | Mode | Wire Bytes | Wire % | Status |",
            "| :--- | :--- | ---: | ---: | :--- |",
        ]
        for r in e3["results"]:
            lines.append(
                f"| `{r['runner']}` | `{r['storage_mode']}` | {_fmt_num(r.get('wire_bytes'))} | "
                f"{_fmt_num(r.get('wire_pct'), '%')} | {_status(r.get('ok'))} |"
            )
        guards_ok = all(g.get("ok") for g in e3.get("guards", []))
        fo_ok = bool(e3.get("failover", {}).get("ok"))
        lines += ["", f"- Corruption guards (rogue 200 / bad Content-Range): **{_status(guards_ok)}**", f"- Edge failover single-step rotation: **{_status(fo_ok)}**", ""]

    e4 = data.get("E4_batch_redirect_stdout", {})
    if e4:
        if e4.get("batch"):
            lines += [
                "**E4 Batch Concurrency & Parity Checks**",
                "",
                "| Runner | File Conc. | Completed | Failed | Skipped Rerun | Wall (s) | Failed Manifest | Status |",
                "| :--- | ---: | ---: | ---: | ---: | ---: | :--- | :--- |",
            ]
            for r in e4["batch"]:
                lines.append(
                    f"| `{r['runner']}` | {r['file_concurrency']} | {r['completed']} | {r['failed']} | "
                    f"{r['skipped_on_rerun']} | {_fmt_num(r.get('wall_seconds'))} | {_status(r.get('failed_manifest_ok'))} | {_status(r.get('ok'))} |"
                )
            lines.append("")
        edge_ok = ", ".join(f"`{r['runner']}`={_status(r.get('ok'))}" for r in e4.get("edge_race_stdout", []))
        redir_ok = ", ".join(f"`{r['runner']}`={_status(r.get('ok'))}" for r in e4.get("redirect_302", []))
        rb_ok = _status(e4.get("progress_rollback", {}).get("ok"))
        lines += [
            f"- `--edge-race` pure JSON stdout: {edge_ok or '—'}",
            f"- HTTP `302` redirect parity: {redir_ok or '—'}",
            f"- `_ProgressTracker.sub_bytes` rollback: **{rb_ok}**",
            "",
        ]
    return lines


def _render_colab(host: str, data: dict[str, Any]) -> list[str]:
    lines = [f"### Colab Stage ({host} / mode={data.get('mode')}) — {_status(data.get('all_ok'))}", ""]
    if data.get("results"):
        lines += [
            "| Mode | API Calls | Wall (s) | Manifest OK | Failed Recorded | Secret Leaked | Status |",
            "| :--- | ---: | ---: | :--- | :--- | :--- | :--- |",
        ]
        for r in data["results"]:
            lines.append(
                f"| `{r['mode']}` | {r.get('api_call_count', '—')} | {_fmt_num(r.get('wall_seconds'))} | "
                f"{_status(r.get('manifest_ok'))} | {_status(r.get('failed_recorded'))} | {r.get('secret_leaked')} | {_status(r.get('ok'))} |"
            )
        sk = data.get("skip_existing", {})
        if sk:
            lines += ["", f"- `--skip-existing` re-run: skipped `{sk.get('skipped_count')}` items, API calls `{sk.get('api_call_count')}` — **{_status(sk.get('ok'))}**", ""]
    return lines


def _render_onedrive(host: str, data: dict[str, Any]) -> list[str]:
    lines = [f"### OneDrive / rclone ({host} / mode={data.get('mode')}) — {_status(data.get('all_ok'))}", ""]
    if data.get("status") == "skipped":
        lines += [f"- Skipped: {data.get('reason')}", ""]
        return lines
    if data.get("results"):
        lines += [
            "| Runner | Relay | Concurrency | File Conc. | Wall (s) | MiB/s | Storage Mode | Status |",
            "| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- |",
        ]
        for r in data["results"]:
            modes = ",".join(r.get("storage_modes", [])) or "—"
            lines.append(
                f"| `{r['runner']}` | `{r['relay']}` | {r['concurrency']} | {r['file_concurrency']} | "
                f"{_fmt_num(r.get('wall_seconds'))} | {_fmt_num(r.get('mibps'))} | `{modes}` | {_status(r.get('ok'))} |"
            )
        lines.append("")
    return lines


def _render_cf_relay(host: str, data: dict[str, Any]) -> list[str]:
    lines = [f"### Network / CF Relay ({host} / {data.get('platform', '?')}) — {_status(data.get('all_ok'))}", ""]
    if data.get("results"):
        lines += [
            "| Arm | Runner | Conc. | Mode | Bytes | MiB/s | Wall (s) | Status |",
            "| :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- |",
        ]
        for r in data["results"]:
            lines.append(
                f"| `{r['arm']}` | `{r['runner']}` | {r['concurrency']} | `{r['storage_mode']}` | "
                f"{_fmt_num(r.get('bytes'))} | {_fmt_num(r.get('mibps'))} | {_fmt_num(r.get('wall_seconds'))} | {_status(r.get('ok'))} |"
            )
        lines.append("")
    for sk in data.get("skipped_arms", []):
        lines.append(f"- Skipped `{sk['arm']}`: {sk['reason']}")
    if data.get("skipped_arms"):
        lines.append("")
    return lines


def summarize_dir(input_dir: Path, *, sanitize: bool = False, redact: list[str] | None = None) -> str:
    files = sorted(input_dir.rglob("*.json"))
    lines = ["# drill-bit Ablation Summary", ""]
    if not files:
        lines.append("No JSON report files found.")
        return "\n".join(lines) + "\n"

    for f in files:
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
        except Exception as exc:
            lines.append(f"- Failed to parse `{f.name}`: {exc}")
            continue
        if not isinstance(data, dict) or "suite" not in data:
            continue
        host = str(data.get("host_label") or f.parent.name or "local")
        suite = data.get("suite")
        if data.get("parse_error"):
            lines += [f"### {suite} ({host}) — FAIL", "", f"- Error: {data['parse_error']}", ""]
            continue
        if suite == "engine":
            lines += _render_engine(host, data)
        elif suite == "colab":
            lines += _render_colab(host, data)
        elif suite == "onedrive":
            lines += _render_onedrive(host, data)
        elif suite == "cf_relay":
            lines += _render_cf_relay(host, data)

    md = "\n".join(lines).rstrip() + "\n"
    if sanitize:
        md = sanitize_text(md, extra_terms=redact or [])
    return md


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--sanitize", action="store_true")
    parser.add_argument("--redact", action="append", default=[])
    args = parser.parse_args(argv)

    md = summarize_dir(args.input_dir, sanitize=args.sanitize, redact=args.redact)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(md, encoding="utf-8")
    else:
        sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
