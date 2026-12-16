# AGENTS.md — drill-bit

Project instructions for coding agents working in this repository. `CLAUDE.md` is a symlink to this file; edit `AGENTS.md`.

## Project Overview

`drill-bit`（钻头）是一个模块化的大规模科研与遥感数据获取框架及 Agent Skill，旨在帮助不同基础设施条件的用户（仅本机、持有免费 Cloudflare 账号、拥有网盘/Colab、或自备轻量云端节点）通过统一的流程高效、断点续传地获取海外公开或授权数据源。

## Repository & Privacy Hygiene (Public Repo)

This repository (`wst-ki/drill-bit`) is **PUBLIC**.

- Personal notes, internal plans, and private discussions belong strictly in gitignored directories (`private/`, `plan/`, `plans/`, `docs/讨论/`, `docs/对话/`, `docs/参考文献/`, and `docs/README.md`).
- **Never** commit credentials, tokens, `.dev.vars`, `.env`, private domains, personal hostnames/IPs, or machine-specific paths into tracked files.
- All example configs and documentation must use generic placeholders (e.g., `https://your-worker.example.com`, `<TOKEN>`) rather than real personal endpoints.
