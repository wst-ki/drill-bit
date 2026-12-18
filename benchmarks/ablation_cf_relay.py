#!/usr/bin/env python3
"""Real-network relay ablation script: direct vs cf-proxy vs cf-r2 vs openlist.

All private endpoints, tokens, and edge-candidate files must be passed via CLI
flags or an untracked local profile JSON (`--profile`). Unconfigured relay arms
are recorded cleanly as `skipped`.
"""
from __future__ import annotations

import argparse
import platform
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "benchmarks") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "benchmarks"))

from common import (
    load_profile,
    parse_json_output,
    resolve_runners,
    run_cli,
    runner_cmd,
    utc_run_id,
    write_json_report,
)

DEFAULT_PUBLIC_RANGE_URL = (
    "https://github.com/wst-ki/drill-bit/releases/download/v0.3.0/"
    "drill-v0.3.0-x86_64-unknown-linux-gnu.tar.gz"
)


def _parse_list(raw: str) -> list[str]:
    return [x.strip() for x in raw.split(",") if x.strip()]


def _parse_int_list(raw: str) -> list[int]:
    return [int(x) for x in _parse_list(raw)]


def _run_arm(
    *,
    arm: str,
    runner: str,
    concurrency: int,
    storage_mode: str,
    extra_args: list[str],
    timeout: int,
) -> dict[str, Any]:
    base_cmd, eng_args = runner_cmd(runner)
    with tempfile.TemporaryDirectory(prefix=f"drill-bench-{arm}-") as td:
        out = Path(td) / "sample.bin"
        cmd = (
            base_cmd
            + ["pull"]
            + eng_args
            + [
                "--concurrency",
                str(concurrency),
                "--storage-mode",
                storage_mode,
                "--output",
                str(out),
            ]
            + extra_args
        )
        try:
            rc, so, se, wall, _ = run_cli(cmd, timeout=timeout)
        except subprocess.TimeoutExpired:
            return {
                "arm": arm,
                "runner": runner,
                "concurrency": concurrency,
                "storage_mode": storage_mode,
                "rc": -1,
                "ok": False,
                "wall_seconds": float(timeout),
                "download_seconds": None,
                "merge_verify_seconds": None,
                "bytes": None,
                "mibps": None,
                "sha256": None,
                "error": f"timeout after {timeout}s",
            }
        ok_json, data = parse_json_output(so)
        timings = data.get("timings", {}) if ok_json else {}
        return {
            "arm": arm,
            "runner": runner,
            "concurrency": concurrency,
            "storage_mode": storage_mode,
            "rc": rc,
            "ok": rc == 0 and ok_json and bool(data.get("sha256")),
            "wall_seconds": wall,
            "download_seconds": timings.get("download_seconds"),
            "merge_verify_seconds": timings.get("merge_verify_seconds"),
            "bytes": data.get("bytes") if ok_json else None,
            "mibps": data.get("download_MiBps") if ok_json else None,
            "sha256": data.get("sha256") if ok_json else None,
            "error": "" if (rc == 0 and ok_json) else (se.strip().splitlines()[-1] if se.strip() else str(data)),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, default=None)
    parser.add_argument("--url", default=None, help="HTTPS Range target URL")
    parser.add_argument("--skip-direct", action="store_true")
    parser.add_argument("--worker-url", default=None)
    parser.add_argument("--cf-token-file", type=Path, default=None)
    parser.add_argument("--openlist-url", default=None)
    parser.add_argument("--openlist-path", default=None)
    parser.add_argument("--openlist-user", default=None)
    parser.add_argument("--openlist-pass-file", type=Path, default=None)
    parser.add_argument("--edge-candidates-file", type=Path, default=None)
    parser.add_argument("--resolve-ip", default=None)
    parser.add_argument("--concurrencies", default="1,4")
    parser.add_argument("--runners", default="rust,python-curl")
    parser.add_argument("--storage-modes", default="direct")
    parser.add_argument("--chunk-mib", default=None, help="Optional fixed chunk size in MiB")
    parser.add_argument("--test-edge-race", action="store_true")
    parser.add_argument("--include-r2", action="store_true")
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--output", default=None)
    args = parser.parse_args(argv)

    prof = load_profile(args.profile)
    cf_prof = prof.get("cf_worker", {}) if isinstance(prof.get("cf_worker"), dict) else {}
    ol_prof = prof.get("openlist", {}) if isinstance(prof.get("openlist"), dict) else {}

    target_url = args.url or prof.get("target_url") or DEFAULT_PUBLIC_RANGE_URL
    worker_url = args.worker_url or cf_prof.get("worker_url")
    cf_token_file = args.cf_token_file or (Path(cf_prof["token_file"]) if cf_prof.get("token_file") else None)
    edge_cands = args.edge_candidates_file or (
        Path(cf_prof["edge_candidates_file"]) if cf_prof.get("edge_candidates_file") else None
    )
    resolve_ip = args.resolve_ip or cf_prof.get("resolve_ip")

    ol_url = args.openlist_url or ol_prof.get("base_url")
    ol_path = args.openlist_path or ol_prof.get("path")
    ol_user = args.openlist_user or ol_prof.get("username") or "admin"
    ol_pass = args.openlist_pass_file or (Path(ol_prof["password_file"]) if ol_prof.get("password_file") else None)

    runners = resolve_runners(args.runners)
    concs = _parse_int_list(args.concurrencies)
    modes = _parse_list(args.storage_modes)
    chunk_args = ["--chunk-mib", str(args.chunk_mib)] if args.chunk_mib else []

    results: list[dict[str, Any]] = []
    skipped_arms: list[dict[str, str]] = []

    if not args.skip_direct:
        for runner in runners:
            for conc in concs:
                for mode in modes:
                    results.append(
                        _run_arm(
                            arm="direct",
                            runner=runner,
                            concurrency=conc,
                            storage_mode=mode,
                            extra_args=["--relay", "direct", "--target", target_url] + chunk_args,
                            timeout=args.timeout,
                        )
                    )
    else:
        skipped_arms.append({"arm": "direct", "reason": "--skip-direct"})

    if worker_url and cf_token_file:
        common_cf = [
            "--worker-url",
            worker_url,
            "--cf-token-file",
            str(cf_token_file),
            "--target",
            target_url,
        ] + chunk_args
        if edge_cands:
            common_cf += ["--edge-candidates-file", str(edge_cands)]

        cf_variants: list[tuple[str, list[str]]] = [("cf-proxy-default", ["--relay", "cf-proxy"] + common_cf)]
        if resolve_ip:
            cf_variants.append(("cf-proxy-fixed-ip", ["--relay", "cf-proxy", "--resolve-ip", resolve_ip] + common_cf))
        if args.test_edge_race:
            cf_variants.append(("cf-proxy-edge-race", ["--relay", "cf-proxy", "--edge-race"] + common_cf))
        if args.include_r2:
            r2_args = ["--relay", "cf-r2"] + common_cf
            if args.test_edge_race:
                r2_args.append("--edge-race")
            elif resolve_ip:
                r2_args += ["--resolve-ip", resolve_ip]
            cf_variants.append(("cf-r2", r2_args))

        for arm_name, arm_args in cf_variants:
            for runner in runners:
                for conc in concs:
                    results.append(
                        _run_arm(
                            arm=arm_name,
                            runner=runner,
                            concurrency=conc,
                            storage_mode=modes[0],
                            extra_args=arm_args,
                            timeout=args.timeout,
                        )
                    )
    else:
        skipped_arms.append(
            {
                "arm": "cf-proxy/cf-r2",
                "reason": "Missing --worker-url / --cf-token-file (or profile cf_worker config)",
            }
        )

    if ol_url and ol_path and ol_pass:
        ol_args = [
            "--relay",
            "openlist",
            "--base-url",
            ol_url,
            "--username",
            ol_user,
            "--password-file",
            str(ol_pass),
            "--target",
            ol_path,
        ] + chunk_args
        if args.test_edge_race:
            ol_args.append("--edge-race")
        for runner in runners:
            for conc in concs:
                results.append(
                    _run_arm(
                        arm="openlist",
                        runner=runner,
                        concurrency=conc,
                        storage_mode=modes[0],
                        extra_args=ol_args,
                        timeout=args.timeout,
                    )
                )
    else:
        skipped_arms.append(
            {
                "arm": "openlist",
                "reason": "Missing --openlist-url / --openlist-path / --openlist-pass-file",
            }
        )

    # Check cross-arm SHA-256 consistency across all successful downloads of the same target URL.
    direct_and_cf_shas = {
        r["sha256"]
        for r in results
        if r["ok"] and r["arm"] != "openlist" and r.get("sha256")
    }
    sha_consistent = len(direct_and_cf_shas) <= 1

    report: dict[str, Any] = {
        "suite": "cf_relay",
        "run_id": utc_run_id(),
        "platform": platform.system(),
        "target_url": target_url,
        "results": results,
        "skipped_arms": skipped_arms,
        "sha_consistent": sha_consistent,
        "all_ok": sha_consistent and all(r["ok"] for r in results),
    }
    write_json_report(args.output, report)
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
