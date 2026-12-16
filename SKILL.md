---
name: drill-bit
description: 模块化大规模科研与遥感数据跨网获取工具（数据源层 → 中转站层 → 用户端层）。当用户希望在不依赖传统 VPN 的情况下，利用 Cloudflare Worker/R2、自定义域名、OpenList 或 Colab+rclone 将海外大型遥感/科研数据高速、断点续传地拉取到本地或国内服务器时使用。
---

# drill-bit（钻头）操作指南

`drill-bit` 采用**三层模块化架构**（`数据源层 Source → 中转站层 Relay → 用户端层 Client`）与**两阶段契约**（`stage` 可选准备 + `pull` 统一拉取），让拥有不同基础设施条件的用户走统一流程完成大规模数据下载。

## 1. 根据用户手头资源选择中转模块

| 用户基础设施 | 推荐 `--relay` | 机制与约束 |
|---|---|---|
| 免费 CF 账号 + 可托管域名 + 已开通 R2 | **`cf-r2`**（CF 路线默认） | **128 MiB 分块、R2 峰值驻留上限 5 GiB**，逐块写入 R2 → 本地拉取并校验 → 立即 `DELETE`；安全低于 10 GB 免费层 |
| 免费 CF 账号 + 可托管域名（未开 R2 / 无外币卡） | **`cf-proxy`** | 纯 Worker Range 透传流式代理，零 R2 存储消耗；也适用于不支持 HTTP 206 Range 的上游源 |
| 仅有免费 CF 账号（完全无域名） | **`cf-r2` / `cf-proxy`**（`*.workers.dev`） | 临时退路：直接填写免费 `*.workers.dev` 地址（按需配 `--resolve-ip`）；国内不如自定义域名稳定 |
| 有 Colab + OneDrive / Google Drive | **`colab-rclone`** (`stage`) → **`openlist`** / **`colab-rclone`** (`pull`) | 先由 Colab + `rclone` 海外高带宽拉取并写入网盘生成 `staged_manifest.json`，再经 OpenList+CF 域名或 `rclone` 断点回拉 |
| 已有 OpenList 实例（含自定义 CF 域名） | **`openlist`** | 校验同源签名 `/api/p/` 或 `/p/` 链接，Range 206 并发分块拉取 |
| 源站国内直连够快 / 海外本机运行 | **`direct`** | 无中转直连，复用同一套分块、断点续传与 SHA-256 校验引擎 |

## 2. 标准执行流程（先探测，再传输）

1. **先 `probe` 核对大小与 Range 支持**（不写大文件到本地）：
   ```bash
   python3 scripts/drill.py probe \
     --relay cf-r2 \
     --worker-url https://your-worker.example.com \
     --cf-token-env DRILL_CF_TOKEN \
     --target 'https://example.org/dataset/scene.tif'
   ```
   - 若 `ranged` 为 `false`，`cf-r2` 无法按块切分，改用 `--relay cf-proxy` 或两阶段 `colab-rclone`。
2. **执行 `pull` 并发分块下载与校验**：
   ```bash
   python3 scripts/drill.py pull \
     --relay cf-r2 \
     --worker-url https://your-worker.example.com \
     --cf-token-env DRILL_CF_TOKEN \
     --target 'https://example.org/dataset/scene.tif' \
     --output ./downloads/scene.tif
   ```
   - 默认 `--chunk-mib 128`、`--concurrency 4`、`--max-inflight-gib 5.0`。
   - 若提供 `--list urls.txt` 或 `--list staged_manifest.json`，改用 `--out-dir ./downloads`。
   - 需要临时指定 Cloudflare 接入 IP 时，传 `--resolve-ip <IP>`（保留域名与 TLS/SNI 校验，不改系统 `hosts`）。
3. **异步 `stage` + `pull`（Colab + rclone 路线）**：
   ```bash
   python3 scripts/drill.py stage \
     --list urls.txt \
     --rclone-remote onedrive:remote-sensing-staging \
     --openlist-prefix /onedrive/remote-sensing-staging \
     --out-dir ./stage-bundle
   ```
   在 Colab 运行生成的 `drill_stage.py` 产出 `staged_manifest.json` 后，本地运行 `drill pull --list staged_manifest.json`（搭配 `--relay openlist` 或 `--relay colab-rclone`）完成拉取与 SHA-256 核验。
4. **OpenList 路径先查询再下载**：
   下载 OpenList 文件前先用 `inspect` 或 `list` 核对真实绝对路径，不猜目录名：
   ```bash
   python3 scripts/drill.py list \
     --base-url https://your-openlist.example.com \
     --password-file ~/.config/drill-bit/openlist.pass \
     --path '/onedrive/remote-sensing'
   ```

## 3. 安全与断点续传红线

- **凭据不进命令行参数与 Git**：密码、Token、Cookie 仅通过 `--password-file` / `--cf-token-file` / `--*-stdin`（非交互管道）或环境变量传入，严禁写进仓库或回显到输出。
- **不覆盖已有目标、不盲删断点**：输出文件已存在时拒绝覆盖；中断后重跑同一输出路径会自动复用 `.<filename>.drill-parts` 断点继续。
- **仅限合法公开或已授权数据**：遵守上游数据源、Cloudflare、Google Colab 及网盘服务条款；不绕过付费墙或未授权访问控制。
