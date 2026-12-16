# AGENTS.md — drill-bit

Project instructions for coding agents working in this repository. `CLAUDE.md` is a symlink to this file; edit `AGENTS.md`.

## Project Overview

`drill-bit`（钻头）是一个模块化的大规模科研与遥感数据获取框架及独立 Agent Skill（`SKILL.md`），采用三层分层架构（`数据源层 Source → 中转站层 Relay → 用户端层 Client`）与两阶段契约（`stage` 可选准备 + `pull` 统一拉取）。

## Repository & Privacy Hygiene (Public Repo)

This repository (`wst-ki/drill-bit`) is **PUBLIC**.

- Personal notes, internal plans, and private discussions belong strictly in gitignored directories (`private/`, `plan/`, `plans/`, `docs/讨论/`, `docs/对话/`, `docs/参考文献/`, and `docs/README.md`).
- **Never** commit credentials, tokens, `.dev.vars`, `.env`, private domains, personal hostnames/IPs, or machine-specific paths into tracked files.
- All example configs and documentation must use generic placeholders (`https://your-worker.example.com`, `https://your-openlist.example.com`, `<TRANSIT_TOKEN>`).
- Keep git commits under a GitHub noreply email (`@users.noreply.github.com`).

## Development & Verification Conventions

- **Zero third-party Python dependencies**: Keep `dependencies = []` in `pyproject.toml` (Python 3.9+ standard library; prefer `curl >= 8.4.0` with stdlib HTTP fallback).
- **Rust CLI (`rust/`)**: Keep `rust/Cargo.toml` self-contained with pure-Rust `rustls` (no system OpenSSL build dependency) and 100% compatible `.drill-parts/state.json` & CLI flag contract with Python.
- **Cloudflare Worker template (`relays/cf-worker/`)**: Keep constant-time Bearer token validation, private/loopback SSRF blocking, streaming `ReadableStream` transfers (no unbounded buffering), and `observability` enabled.
- **Tests & Hygiene Check**: Run before committing or pushing:
  ```bash
  uv run python -m unittest discover -s tests -v
  (cd rust && cargo test)
  uv run python scripts/check_public_hygiene.py --check-git-identity
  ```
