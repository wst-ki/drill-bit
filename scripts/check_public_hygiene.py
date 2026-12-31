#!/usr/bin/env python3
"""Public repository privacy and hygiene guard for drill-bit."""
from __future__ import annotations

import argparse
import fnmatch
import os
import re
import subprocess
import sys
from pathlib import Path, PurePosixPath
from typing import Iterable

FORBIDDEN_DIR_PREFIXES = (
    "private/",
    "plan/",
    "plans/",
    "docs/讨论/",
    "docs/对话/",
    "docs/参考文献/",
    ".local/",
    "scratch/",
    "tmp/",
    "outputs/",
    "secrets/",
    ".venv/",
    "drill-stage-bundle/",
    "stage-bundle/",
)

FORBIDDEN_EXACT_PATHS = {
    "docs/README.md",
}

FORBIDDEN_FILENAME_PATTERNS = (
    ".env",
    ".env.*",
    ".dev.vars",
    "*.pem",
    "*.key",
    "auth.json",
    "token.json",
    "*_token.json",
    "*.token",
    "openlist.pass",
    "config.json",
    "pull.json",
    "rclone.conf",
    "stage_plan.json",
    "staged_manifest.json",
    "failed_manifest.json",
    "failed_manifest.*.json",
    "failed_stage.json",
    "failed_stage.*.json",
    "RUN_IN_COLAB.md",
    "urls.txt",
    "credentials*.json",
    ".DS_Store",
)

ALLOWED_FILENAMES = {
    ".env.example",
    ".dev.vars.example",
}

HOME_PATH_RE = re.compile(
    r"(?:/Users/[A-Za-z0-9._-]+/|/home/[A-Za-z0-9._-]+/|[A-Za-z]:\\Users\\[A-Za-z0-9._-]+\\)"
)

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("private key block", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")),
    ("GitHub classic token", re.compile(r"\bghp_[A-Za-z0-9]{20,}\b")),
    ("GitHub OAuth token", re.compile(r"\bgho_[A-Za-z0-9]{20,}\b")),
    ("GitHub fine-grained PAT", re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b")),
    ("AWS access key ID", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
)


def is_forbidden_path(rel_path: str) -> str | None:
    normalized = rel_path.replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    if normalized in FORBIDDEN_EXACT_PATHS:
        return f"forbidden private path: {normalized}"
    if any(part.endswith(".drill-parts") for part in PurePosixPath(normalized).parts):
        return f"forbidden transfer checkpoint: {normalized}"
    for prefix in FORBIDDEN_DIR_PREFIXES:
        if normalized.startswith(prefix):
            return f"forbidden private directory ({prefix}): {normalized}"
    name = PurePosixPath(normalized).name
    if name in ALLOWED_FILENAMES:
        return None
    for pattern in FORBIDDEN_FILENAME_PATTERNS:
        if fnmatch.fnmatch(name, pattern):
            return f"forbidden sensitive/local filename ({pattern}): {normalized}"
    return None


def scan_text(text: str, *, context: str, blocklist: Iterable[str] = ()) -> list[str]:
    violations: list[str] = []
    if HOME_PATH_RE.search(text):
        violations.append(f"{context}: contains host home-directory path")
    for label, pattern in SECRET_PATTERNS:
        if pattern.search(text):
            violations.append(f"{context}: contains potential {label}")
    lowered = text.lower()
    for term in blocklist:
        if term.lower() in lowered:
            violations.append(f"{context}: matches blocklist term")
            break
    return violations


def scan_repo(repo_root: Path, *, blocklist: Iterable[str] = (), staged_only: bool = False) -> list[str]:
    args = (["diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z"] if staged_only
            else ["ls-files", "-z", "--cached", "--others", "--exclude-standard"])
    proc = subprocess.run(
        ["git", "-C", str(repo_root), *args],
        capture_output=True,
        check=True,
    )
    # -z prevents Git from quoting UTF-8 paths, tabs and newlines.
    files = [os.fsdecode(name) for name in proc.stdout.split(b"\0") if name]

    violations: list[str] = []
    for rel in files:
        reason = is_forbidden_path(rel)
        if reason:
            violations.append(reason)
            continue
        p = repo_root / rel
        if staged_only:
            # The index may differ from the working file after a partial add.
            raw = subprocess.run(
                ["git", "-C", str(repo_root), "cat-file", "blob", f":{rel}"],
                check=True, capture_output=True,
            ).stdout
        elif p.is_file() and not p.is_symlink():
            raw = p.read_bytes()
        else:
            continue
        if b"\x00" in raw or rel == "scripts/check_public_hygiene.py":
            continue
        violations.extend(scan_text(raw.decode("utf-8", errors="replace"), context=rel, blocklist=blocklist))
    return violations


def check_git_identity(repo_root: Path) -> str | None:
    if os.environ.get("DRILL_ALLOW_CUSTOM_EMAIL") == "1":
        return None
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "config", "user.email"],
        capture_output=True,
        text=True,
    )
    email = proc.stdout.strip()
    if proc.returncode != 0 or not email:
        return "git user.email is not configured"
    if not email.endswith("@users.noreply.github.com"):
        return "git user.email must end with @users.noreply.github.com"
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--staged", action="store_true")
    parser.add_argument("--check-git-identity", action="store_true")
    parser.add_argument("--blocklist", type=Path, default=None)
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parents[1]
    blocklist: list[str] = []
    if args.blocklist and args.blocklist.is_file():
        blocklist = [
            line.strip()
            for line in args.blocklist.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")
        ]

    violations = scan_repo(repo_root, blocklist=blocklist, staged_only=args.staged)
    if args.check_git_identity:
        ident_err = check_git_identity(repo_root)
        if ident_err:
            violations.append(ident_err)

    if violations:
        for v in violations:
            print(f"PRIVACY_VIOLATION: {v}", file=sys.stderr)
        return 1
    print("OK: public hygiene check passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
