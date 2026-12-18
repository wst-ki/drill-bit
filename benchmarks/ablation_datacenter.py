#!/usr/bin/env python3
"""Multi-host / datacenter ablation orchestrator (zero hardcoded hosts or IPs).

Runs selected benchmark suites locally (`local`) and/or on user-supplied SSH
aliases (`<ssh-alias>` or `<ssh-alias>=<public-label>`), gathers structured
JSON results into `outputs/ablation/<run-id>/`, and emits a summary Markdown
table via `benchmarks/summarize.py`.
"""
from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
BENCH_DIR = REPO_ROOT / "benchmarks"
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from common import default_output_dir, sanitize_text

VALID_SUITES = ("engine", "colab", "onedrive", "cf_relay")


def _parse_host_spec(spec: str) -> tuple[str, str]:
    if "=" in spec:
        alias, label = spec.split("=", 1)
        return alias.strip(), label.strip()
    cleaned = spec.strip()
    return cleaned, cleaned


def _suite_args(suite: str, *, quick: bool, url: str | None, runners: str | None) -> list[str]:
    args: list[str] = ["--output", "-"]
    if suite == "engine":
        if quick:
            args.append("--quick")
        if runners:
            args += ["--runners", runners]
    elif suite == "colab":
        args += ["--mode", "mock"]
        if quick:
            args += ["--file-count", "6", "--mock-latency-ms", "15"]
    elif suite == "onedrive":
        args.append("--mock")
        if quick:
            args += ["--file-count", "4", "--mock-latency-ms", "15"]
        if runners:
            args += ["--runners", runners]
    elif suite == "cf_relay":
        if url:
            args += ["--url", url]
        if runners:
            args += ["--runners", runners]
        if quick:
            args += ["--concurrencies", "1,4", "--storage-modes", "direct"]
    return args


def _run_suite_on_host(
    *,
    alias: str,
    label: str,
    suite: str,
    remote_repo: str,
    quick: bool,
    url: str | None,
    runners: str | None,
    out_dir: Path,
    timeout: int,
) -> tuple[bool, Path]:
    script_rel = f"benchmarks/ablation_{suite}.py"
    extra = _suite_args(suite, quick=quick, url=url, runners=runners)
    dest = out_dir / label / f"{suite}.json"
    dest.parent.mkdir(parents=True, exist_ok=True)

    print(f"[orchestrator] host={label} suite={suite} ...", file=sys.stderr, flush=True)
    if alias == "local":
        cmd = [sys.executable, str(REPO_ROOT / script_rel)] + extra
    else:
        remote_cmd = (
            f"cd {shlex.quote(remote_repo)} && "
            f"python3 {shlex.quote(script_rel)} "
            + " ".join(shlex.quote(a) for a in extra)
        )
        # Keep `~/` unquoted so the remote shell expands it cleanly.
        if remote_repo.startswith("~/"):
            escaped_repo = "~/" + shlex.quote(remote_repo[2:])
            remote_cmd = (
                f"cd {escaped_repo} && "
                f"python3 {shlex.quote(script_rel)} "
                + " ".join(shlex.quote(a) for a in extra)
            )
        cmd = ["ssh", "-o", "ConnectTimeout=10", alias, remote_cmd]

    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )
    raw_out = proc.stdout.strip()
    try:
        parsed = json.loads(raw_out)
        if not isinstance(parsed, dict):
            raise ValueError("JSON root is not an object")
        parsed["host_label"] = label
        dest.write_text(json.dumps(parsed, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        ok = proc.returncode == 0 and bool(parsed.get("all_ok", proc.returncode == 0))
    except Exception as exc:
        err_payload: dict[str, Any] = {
            "suite": suite,
            "host_label": label,
            "rc": proc.returncode,
            "all_ok": False,
            "parse_error": str(exc),
            "stdout_tail": sanitize_text(raw_out[-400:]),
            "stderr_tail": sanitize_text(proc.stderr[-400:]),
        }
        dest.write_text(json.dumps(err_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        ok = False
    print(f"[orchestrator] host={label} suite={suite} -> {'OK' if ok else 'FAIL'} ({dest.name})", file=sys.stderr, flush=True)
    return ok, dest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--host",
        action="append",
        dest="hosts",
        default=None,
        help="Host spec: 'local', '<ssh-alias>', or '<ssh-alias>=<label>' (repeatable)",
    )
    parser.add_argument("--remote-repo", default="~/projects/drill-bit")
    parser.add_argument("--suites", default="engine,colab,onedrive,cf_relay")
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--url", default=None, help="Optional HTTPS Range URL for cf_relay direct arm")
    parser.add_argument("--runners", default=None)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--sanitize", action="store_true")
    parser.add_argument("--redact", action="append", default=[])
    args = parser.parse_args(argv)

    host_specs = [_parse_host_spec(h) for h in (args.hosts or ["local"])]
    suites = [s.strip() for s in args.suites.split(",") if s.strip()]
    bad = [s for s in suites if s not in VALID_SUITES]
    if bad:
        parser.error(f"Unknown suite(s): {', '.join(bad)}; choose from {', '.join(VALID_SUITES)}")

    out_dir = (args.out_dir or default_output_dir("dualhost" if len(host_specs) > 1 else "local")).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    all_ok = True
    redact_terms = list(args.redact)
    for alias, label in host_specs:
        if alias != "local" and alias != label:
            redact_terms.append(alias)
        for suite in suites:
            ok, _ = _run_suite_on_host(
                alias=alias,
                label=label,
                suite=suite,
                remote_repo=args.remote_repo,
                quick=args.quick,
                url=args.url,
                runners=args.runners,
                out_dir=out_dir,
                timeout=args.timeout,
            )
            if not ok:
                all_ok = False

    summary_path = out_dir / "summary.md"
    sum_cmd = [
        sys.executable,
        str(BENCH_DIR / "summarize.py"),
        "--input-dir",
        str(out_dir),
        "--output",
        str(summary_path),
    ]
    if args.sanitize:
        sum_cmd.append("--sanitize")
    for term in redact_terms:
        sum_cmd += ["--redact", term]
    subprocess.run(sum_cmd, check=False)

    print(f"[orchestrator] Summary written to {summary_path}", file=sys.stderr, flush=True)
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
