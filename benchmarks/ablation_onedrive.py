#!/usr/bin/env python3
"""OneDrive / cloud rclone direct-pull ablation script (mock offline or real remote).

Never reads, prints, or modifies `rclone.conf`. Optional comparison against an
OpenList endpoint when supplied via CLI flags or a local benchmark profile.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "benchmarks") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "benchmarks"))

from common import (
    create_mock_rclone,
    load_profile,
    make_deterministic_payload,
    parse_json_output,
    resolve_runners,
    run_cli,
    runner_cmd,
    sha256_bytes,
    utc_run_id,
    write_json_report,
)


def _parse_int_list(raw: str) -> list[int]:
    return [int(x.strip()) for x in raw.split(",") if x.strip()]


def run_mock(
    runners: list[str],
    *,
    file_count: int,
    file_kib: int,
    concurrencies: list[int],
    file_concurrencies: list[int],
    latency_ms: int,
) -> dict[str, Any]:
    rclone_runners = [r for r in runners if r in ("rust", "python-curl")] or runners[:1]
    results: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="drill-bench-od-") as td:
        td_path = Path(td)
        fake_bin = td_path / "bin"
        remote_root = td_path / "remote"
        stage_dir = remote_root / "staging"
        stage_dir.mkdir(parents=True)
        api_log = td_path / "rclone_api.log"
        create_mock_rclone(fake_bin, remote_root, api_log, latency_ms=latency_ms)

        items = []
        for i in range(file_count):
            name = f"scene_{i:02d}.tif"
            data = make_deterministic_payload(file_kib * 1024, seed_offset=i + 1)
            (stage_dir / name).write_bytes(data)
            items.append(
                {
                    "staged_path": f"mock:staging/{name}",
                    "output_name": name,
                    "size": len(data),
                    "sha256": sha256_bytes(data),
                }
            )
        manifest = td_path / "staged_manifest.json"
        manifest.write_text(json.dumps({"version": 1, "relay_hint": "rclone", "items": items}), encoding="utf-8")

        env_extra = {"PATH": f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '')}"}
        for runner in rclone_runners:
            base_cmd, _eng = runner_cmd(runner)
            for conc in concurrencies:
                for fc in file_concurrencies:
                    if fc > conc:
                        continue
                    out_dir = td_path / f"dl_{runner}_c{conc}_fc{fc}"
                    api_log.write_text("", encoding="utf-8")
                    cmd = base_cmd + [
                        "pull",
                        "--relay",
                        "colab-rclone",
                        "--list",
                        str(manifest),
                        "--out-dir",
                        str(out_dir),
                        "--concurrency",
                        str(conc),
                        "--file-concurrency",
                        str(fc),
                    ]
                    rc, so, se, wall, _ = run_cli(cmd, env_extra=env_extra, timeout=120)
                    ok_json, data = parse_json_output(so)
                    completed = len(data.get("completed", [])) if ok_json else 0
                    storage_modes = (
                        sorted({str(c.get("storage_mode")) for c in data.get("completed", [])})
                        if ok_json
                        else []
                    )
                    results.append(
                        {
                            "runner": runner,
                            "relay": "colab-rclone-mock",
                            "concurrency": conc,
                            "file_concurrency": fc,
                            "rc": rc,
                            "ok": rc == 0 and ok_json and completed == file_count,
                            "completed": completed,
                            "storage_modes": storage_modes,
                            "wall_seconds": wall,
                            "error": "" if (rc == 0 and ok_json) else (se[-300:] or str(data)),
                        }
                    )

    return {
        "suite": "onedrive",
        "mode": "mock",
        "run_id": utc_run_id(),
        "platform": platform.system(),
        "file_count": file_count,
        "file_kib": file_kib,
        "mock_latency_ms": latency_ms,
        "results": results,
        "all_ok": all(r["ok"] for r in results),
    }


def run_real(
    runners: list[str],
    *,
    remote: str | None,
    manifest_path: Path | None,
    concurrencies: list[int],
    file_concurrencies: list[int],
    openlist_url: str | None,
    openlist_path: str | None,
    openlist_user: str | None,
    openlist_pass_file: Path | None,
) -> dict[str, Any]:
    if not shutil.which("rclone"):
        return {
            "suite": "onedrive",
            "mode": "real",
            "run_id": utc_run_id(),
            "platform": platform.system(),
            "status": "skipped",
            "reason": "rclone is not installed on this host",
            "results": [],
            "all_ok": True,
        }
    if not remote and not manifest_path:
        return {
            "suite": "onedrive",
            "mode": "real",
            "run_id": utc_run_id(),
            "platform": platform.system(),
            "status": "skipped",
            "reason": "No --remote or --manifest supplied (use --mock for offline testing)",
            "results": [],
            "all_ok": True,
        }

    rclone_runners = [r for r in runners if r in ("rust", "python-curl")] or runners[:1]
    results: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="drill-bench-od-real-") as td:
        td_path = Path(td)
        for runner in rclone_runners:
            base_cmd, _eng = runner_cmd(runner)
            for conc in concurrencies:
                if manifest_path:
                    for fc in file_concurrencies:
                        if fc > conc:
                            continue
                        out_dir = td_path / f"real_{runner}_c{conc}_fc{fc}"
                        cmd = base_cmd + [
                            "pull",
                            "--relay",
                            "colab-rclone",
                            "--list",
                            str(manifest_path),
                            "--out-dir",
                            str(out_dir),
                            "--concurrency",
                            str(conc),
                            "--file-concurrency",
                            str(fc),
                        ]
                        rc, so, se, wall, _ = run_cli(cmd, timeout=600)
                        ok_json, data = parse_json_output(so)
                        results.append(
                            {
                                "runner": runner,
                                "relay": "colab-rclone",
                                "concurrency": conc,
                                "file_concurrency": fc,
                                "rc": rc,
                                "ok": rc == 0 and ok_json,
                                "wall_seconds": wall,
                                "error": "" if rc == 0 else (se[-300:] or str(data)),
                            }
                        )
                elif remote:
                    out = td_path / f"real_{runner}_c{conc}.bin"
                    cmd = base_cmd + [
                        "pull",
                        "--relay",
                        "colab-rclone",
                        "--target",
                        remote,
                        "--concurrency",
                        str(conc),
                        "--output",
                        str(out),
                    ]
                    rc, so, se, wall, _ = run_cli(cmd, timeout=600)
                    ok_json, data = parse_json_output(so)
                    results.append(
                        {
                            "runner": runner,
                            "relay": "colab-rclone",
                            "concurrency": conc,
                            "file_concurrency": 1,
                            "rc": rc,
                            "ok": rc == 0 and ok_json,
                            "bytes": data.get("bytes") if ok_json else None,
                            "mibps": data.get("download_MiBps") if ok_json else None,
                            "sha256": data.get("sha256") if ok_json else None,
                            "wall_seconds": wall,
                            "error": "" if rc == 0 else (se[-300:] or str(data)),
                        }
                    )

        if openlist_url and openlist_path and openlist_pass_file:
            base_cmd, _ = runner_cmd(rclone_runners[0])
            out = td_path / "openlist_cmp.bin"
            cmd = base_cmd + [
                "pull",
                "--relay",
                "openlist",
                "--base-url",
                openlist_url,
                "--username",
                openlist_user or "admin",
                "--password-file",
                str(openlist_pass_file),
                "--target",
                openlist_path,
                "--concurrency",
                str(max(concurrencies)),
                "--output",
                str(out),
            ]
            rc, so, se, wall, _ = run_cli(cmd, timeout=600)
            ok_json, data = parse_json_output(so)
            results.append(
                {
                    "runner": rclone_runners[0],
                    "relay": "openlist",
                    "concurrency": max(concurrencies),
                    "file_concurrency": 1,
                    "rc": rc,
                    "ok": rc == 0 and ok_json,
                    "bytes": data.get("bytes") if ok_json else None,
                    "mibps": data.get("download_MiBps") if ok_json else None,
                    "sha256": data.get("sha256") if ok_json else None,
                    "wall_seconds": wall,
                    "error": "" if rc == 0 else (se[-300:] or str(data)),
                }
            )

    return {
        "suite": "onedrive",
        "mode": "real",
        "run_id": utc_run_id(),
        "platform": platform.system(),
        "results": results,
        "all_ok": all(r["ok"] for r in results) if results else True,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, default=None)
    parser.add_argument("--mock", action="store_true", help="Run offline mock rclone concurrency ablation")
    parser.add_argument("--file-count", type=int, default=6)
    parser.add_argument("--file-kib", type=int, default=64)
    parser.add_argument("--mock-latency-ms", type=int, default=40)
    parser.add_argument("--remote", default=None, help="Real rclone path, e.g. onedrive:staging/sample.tif")
    parser.add_argument("--manifest", type=Path, default=None, help="Real staged_manifest.json path")
    parser.add_argument("--openlist-url", default=None)
    parser.add_argument("--openlist-path", default=None)
    parser.add_argument("--openlist-user", default=None)
    parser.add_argument("--openlist-pass-file", type=Path, default=None)
    parser.add_argument("--concurrencies", default="1,4")
    parser.add_argument("--file-concurrencies", default="1,2")
    parser.add_argument("--runners", default=None)
    parser.add_argument("--output", default=None)
    args = parser.parse_args(argv)

    prof = load_profile(args.profile)
    od_prof = prof.get("onedrive", {}) if isinstance(prof.get("onedrive"), dict) else {}
    ol_prof = prof.get("openlist", {}) if isinstance(prof.get("openlist"), dict) else {}
    runners = resolve_runners(args.runners)
    concs = _parse_int_list(args.concurrencies)
    fconcs = _parse_int_list(args.file_concurrencies)

    if args.mock:
        report = run_mock(
            runners,
            file_count=args.file_count,
            file_kib=args.file_kib,
            concurrencies=concs,
            file_concurrencies=fconcs,
            latency_ms=args.mock_latency_ms,
        )
    else:
        report = run_real(
            runners,
            remote=args.remote or od_prof.get("remote"),
            manifest_path=args.manifest or (Path(od_prof["manifest"]) if od_prof.get("manifest") else None),
            concurrencies=concs,
            file_concurrencies=fconcs,
            openlist_url=args.openlist_url or ol_prof.get("base_url"),
            openlist_path=args.openlist_path or ol_prof.get("path"),
            openlist_user=args.openlist_user or ol_prof.get("username"),
            openlist_pass_file=args.openlist_pass_file or (Path(ol_prof["password_file"]) if ol_prof.get("password_file") else None),
        )

    write_json_report(args.output, report)
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
