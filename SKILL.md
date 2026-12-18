---
name: drill-bit
description: 模块化大规模科研与遥感数据跨网获取工具（数据源层 → 中转站层 → 用户端层）。当用户希望在不依赖传统 VPN 的情况下，利用 Cloudflare Worker/R2、自定义域名、OpenList 或 Colab+rclone 将海外大型遥感/科研数据高速、断点续传地拉取到本地或国内服务器时使用。
---

# drill-bit（钻头）操作指南

`drill-bit` 采用**三层模块化架构**（`数据源层 Source → 中转站层 Relay → 用户端层 Client`）与**两阶段契约**（`stage` 可选准备 + `pull` 统一拉取），让拥有不同基础设施条件的用户组合各自模块、走统一流程完成大规模数据下载。

## 1. 根据用户手头资源选择中转模块

| 用户基础设施 | 推荐 `--relay` | 机制与约束 |
|---|---|---|
| 免费 CF 账号 + 可托管域名（**默认免 R2 · 速度首选**） | **`cf-proxy` + `--edge-race` / `--resolve-ip`** | 纯 Worker Range 透传流式代理，零 R2 存储、免绑卡即可部署；国内常规机房实测 **`19.5–63.8 MiB/s`**，广州受限出口实测 **`7.4 MiB/s`**（直连超时） |
| 免费 CF 账号 + 可托管域名 + 已开 R2 | **`cf-r2` + `--edge-race`** | **128 MiB 分块、R2 峰值驻留上限 5 GiB**，逐块写入 R2 → 拉取校验 → 立即 `DELETE`；Rust 实测 **`4.6–9.5 MiB/s`**，适合需要 R2 分块缓冲场景 |
| 仅有免费 CF 账号（无域名） | `*.workers.dev`（不推荐） | 实测在国内多地受限网络均不可达，仅限非受限网络或海外环境 |
| 有 Colab + OneDrive（**零 CF · 零域名**） | **`colab-rclone`** (`stage` → `pull`) | **OneDrive 直接作为中转站**（国内多网络可直连），无需 CF/域名/OpenList；152 MiB 样本实测 **`8.6 MiB/s`**，支持 `--target 'onedrive:dir/file.tif'` 直接探测与拉取 |
| 有 Colab + Google Drive / 受限出口 | **`colab-rclone`** (`stage`) → **`openlist`** (`pull`) | 先由 Colab + `rclone` 海外拉取并写入网盘生成 `staged_manifest.json`，再经 OpenList+CF 域名回拉（已有 `4.2+ TiB` 生产链实测峰值 `34.9–43.9 MiB/s`） |
| 已有 OpenList 实例（含自定义 CF 域名） | **`openlist`** | 校验同源签名 `/api/p/` 或 `/p/` 链接，Range 206 并发分块拉取（广州受限机长期均值 **`8.9 MiB/s`** / 峰值 `34.9 MiB/s`；常规机房 `43.9 MiB/s`） |
| GEE 常见下载参考建议（直链 vs 存 Google Drive） | 直链可选 **`cf-proxy`**；存 GD 可选 **`openlist`** | 两种仅为常见参考路线：GEE `getDownloadURL`/GCS 直链较考验用户端带宽，可走 `cf-proxy + --edge-race`；若已用 `Export.toDrive` 存到 Google Drive，GEE 已等价完成 `stage`，通常走 `OpenList + CF` 分块回拉更快（未搭 OpenList 可退回 `--relay colab-rclone` + `rclone`） |
| 什么都没有（暂未配域名的零起步用户） | 先尝试 **`direct`**，再按需补 Cloudflare 免费链路 | `direct` 保留分块并发与断点续传；若直连超时或断流，引导按免费域名 / Cloudflare 免费层指南逐步接入 `cf-proxy` 或 `colab-rclone` |

> **中立前置条件提示**：
> - **自定义域名**：仅当用户明确询问获取渠道时说明“需位于公共后缀列表 PSL 内、支持修改 NS 托管至 Cloudflare”，不推荐具体域名服务商，可提示到 Bilibili 搜索 `cloudflare托管`、`免费域名`。
> - **R2 与银行卡**：开通 Cloudflare R2 通常需绑定国际信用卡（信用卡申请本身通常免费，R2 免费层每月含 10 GB 存储且免出口流量费），不做任何办卡或购买推荐；**不绑卡用户默认直接使用免 R2 的 `cf-proxy`（且吞吐更快）**。

## 2. 标准执行流程（先体检/探测，再传输）

> 环境已安装 Rust 二进制 `drill` 时优先使用 `drill <子命令>`；无编译/二进制环境时使用 `python3 scripts/drill.py <子命令>`，参数、配置与 `.drill-parts/state.json` 断点格式完全兼容。

0. **首次配置向导（`setup`）与一键体检（`doctor`）**：
   ```bash
   drill setup                               # 交互写入 ~/.config/drill-bit/config.json 与 0600 独立凭据文件
   drill doctor --json                       # 自动读取默认配置，检测直连/Worker/鉴权/推荐路线（不回显令牌）
   ```
   - 完成 `setup` 后日常拉取只需一行 `drill pull 'https://example.org/dataset/scene.tif'`（默认开启 `edge_race`、Top-3 故障切换池、单文件偏移直写 `1×` 磁盘占用与 TTY 实时进度条）。
1. **用 `edge-check` 筛查或传 `--edge-race` 两阶段优选入口 IP**（国内/受限网络必做）：
   ```bash
   drill edge-check --base-url https://your-worker.example.com --cf-token-env DRILL_CF_TOKEN
   ```
   - 传入 CF Token 时自动启用两阶段优选（阶段 1 并发探 RTT，阶段 2 对前 3 个节点做 `1 MiB` `/probe` 微测速；旧版 Worker 返回 404 时优雅回退 RTT 排序；传 `--speed-bytes 0` 可仅测 RTT）。
2. **再 `probe` 核对大小与 HTTP 206 Range 支持**（不写大文件到本地）：
   ```bash
   drill probe \
     --relay cf-proxy \
     --worker-url https://your-worker.example.com \
     --cf-token-env DRILL_CF_TOKEN \
     --edge-race \
     --target 'https://example.org/dataset/scene.tif'
   ```
   - 若使用 `cf-r2` 且 `ranged` 为 `false`，改用 `--relay cf-proxy` 或两阶段 `colab-rclone`。
3. **执行 `pull` 并发分块下载与 SHA-256 校验**：
   ```bash
   drill pull \
     --relay cf-proxy \
     --worker-url https://your-worker.example.com \
     --cf-token-env DRILL_CF_TOKEN \
     --edge-race \
     --target 'https://example.org/dataset/scene.tif' \
     --output ./downloads/scene.tif
   ```
   - 默认 `--chunk-mib auto`（按文件大小与并发度自动选择 `4–128 MiB`，并自动延续旧断点原分块大小）、`--storage-mode auto`（新任务默认单文件偏移直写 `data.downloading` 省一半磁盘，兼容旧版 `000000.part` 断点续传，遇到断流支持块内 `Range` 续传与备用边缘 IP 故障切换）、`--concurrency 4`（批量清单可用 `--file-concurrency 2..4 --skip-existing --continue-on-error`，失败项自动写入 `failed_manifest.json` 以便复跑）。
   - 远程 SSH 跑长任务请使用 `setsid drill pull ... --cf-token-file ~/.config/drill-bit/transit.token < /dev/null > drill.log 2>&1 &`，避免使用 `nohup` 或 `--cf-token-stdin`。
4. **异步 `stage` + `pull`（Colab + OneDrive 零 CF 直拉，或转接 OpenList + CF）**：
   - 可直接使用交互式 Notebook [`relays/colab-rclone/drill_stage.ipynb`](relays/colab-rclone/drill_stage.ipynb)（支持 `--skip-existing`、`--sync-remote-manifest`、`--continue-on-error` 与小文件 `--pack-tar` 防 429）。
   ```bash
   # 1) 生成 Colab 转存任务包（纯 OneDrive 零 CF 路线无需 --openlist-prefix）
   drill stage \
     --list urls.txt \
     --rclone-remote onedrive:remote-sensing-staging \
     --out-dir ./stage-bundle
   ```
   在 Colab 运行生成的 `drill_stage.py`（或 Notebook）产出 `staged_manifest.json` 后，本机执行：
   ```bash
   # 批量按 staged_manifest.json 拉取（支持 --skip-existing 与 --file-concurrency）
   drill pull --relay colab-rclone --list staged_manifest.json --skip-existing --file-concurrency 2 --concurrency 4 --out-dir ./downloads
   drill probe --relay colab-rclone --target 'onedrive:remote-sensing-staging/scene.tif'
   ```
   若遇 Google Drive（国内不可直连）或受限机房直连 OneDrive 抖动，在 `stage` 时补 `--openlist-prefix /gdrive/...`，下半段改用 `--relay openlist --edge-race` 无缝接力即可。
5. **OpenList 路径先查询再下载**：
   ```bash
   drill list \
     --base-url https://your-openlist.example.com \
     --password-file ~/.config/drill-bit/openlist.pass \
     --path '/onedrive/remote-sensing'
   ```

## 3. 安全与断点续传红线

- **凭据不进命令行参数与 Git**：密码、Token、Cookie 仅通过 `--password-file` / `--cf-token-file` / `--*-stdin`（非交互管道）或环境变量传入，严禁写进仓库或回显到输出。
- **不覆盖已有目标、不盲删断点**：输出文件已存在时拒绝覆盖；中断后重跑同一输出路径会自动复用 `.<filename>.drill-parts` 断点继续。
- **仅限合法公开或已授权数据**：遵守上游数据源、Cloudflare、Google Colab 及网盘服务条款；不绕过付费墙或未授权访问控制。
