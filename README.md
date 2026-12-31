<p align="center">
  <img src="assets/logo.svg" alt="drill-bit logo" width="120" height="120" />
</p>

<h1 align="center">drill-bit（钻头）</h1>

<p align="center">
  <a href="https://github.com/wst-ki/drill-bit/releases"><img src="https://img.shields.io/github/v/release/wst-ki/drill-bit?color=f0cd8f&style=flat-square" alt="GitHub 最新发布版" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-48b8d0?style=flat-square" alt="MIT License" /></a>
  <img src="https://img.shields.io/badge/Rust-reqwest%20%2B%20rustls-0d354f?style=flat-square" alt="Rust CLI" />
  <img src="https://img.shields.io/badge/Python-3.9%2B%20zero--deps-0d354f?style=flat-square" alt="Python Zero Deps" />
  <a href="https://colab.research.google.com/github/wst-ki/drill-bit/blob/main/relays/colab-rclone/drill_stage.ipynb"><img src="https://colab.research.google.com/assets/colab-badge.svg" alt="Open In Colab" /></a>
  <a href="https://deploy.workers.cloudflare.com/?url=https://github.com/wst-ki/drill-bit/tree/main/relays/cf-worker/quick-deploy"><img src="https://img.shields.io/badge/Deploy_to-Cloudflare_Workers-f38020?style=flat-square&logo=cloudflare&logoColor=white" alt="Deploy to Cloudflare Workers" /></a>
  <a href="https://www.bilibili.com/video/BV1y7ULzdEf2/"><img src="https://img.shields.io/badge/Bilibili-4K%E8%AF%A6%E8%A7%A3-fb7299?style=flat-square&logo=bilibili&logoColor=white" alt="Bilibili 4K Video BV1y7ULzdEf2" /></a>
</p>

> 面向科研与遥感用户的**模块化大规模数据获取框架与独立 Agent Skill**：不用传统 VPN，通过 **数据源层 → 中转站层 → 用户端层** 的自由组合，将分散在不同网络条件下的 **Cloudflare Workers / R2**、**OpenList**、**Colab + rclone** 与**高并发分块断点引擎**统一起来，让不同基础条件的研究者都能用同一套流程把海外数据稳定、逐字节校验地拉回本地。

<p align="center">
  <a href="https://www.bilibili.com/video/BV1y7ULzdEf2/">
    <img src="assets/bilibili-cover.jpg" alt="观看 B 站 4K 原理详解视频（BV1y7ULzdEf2）" width="84%" />
  </a>
</p>
<p align="center">
  <b>▶ 3 分 34 秒 4K 原理详解视频</b>：<a href="https://www.bilibili.com/video/BV1y7ULzdEf2/">前往 Bilibili 观看（BV1y7ULzdEf2）</a> · 离线交互图解见 <a href="docs/relay-principles.html">docs/relay-principles.html</a>
</p>

---

## 为什么需要 drill-bit？

在做遥感影像或地球科学数据时，很多研究者的起点完全不同：
- 有的用户只有一个免费的 Cloudflare 账号和域名（甚至未开通需要绑卡的 R2）；
- 有的用户已经搭好了 OpenList 或拥有 OneDrive / Google Drive + Colab；
- 有的用户希望用 AI Agent（Claude Code / Codex / OpenCode / Antigravity）按统一规范批量拉取；
- **还有的用户什么都没有，但是想要毕业** —— 面对几十 GB 到数 TB 的 Sentinel / Landsat / MODIS / 气候再分析数据，单连接跨洋直连只有几百 KB/s 甚至几分钟一断。

`drill-bit` 把“数据从哪来（Source）”、“中间经过谁（Relay）”和“怎么分块落盘校验（Client）”彻底解耦。你可以**先用手里仅有的东西起步，以后每多一个条件，就即插即用替换掉对应模块**，命令、配置文件与断点格式完全不变。

> **原理看一页就够**：仓内附带可离线浏览的交互式原理与选型图解 [docs/relay-principles.html](docs/relay-principles.html)（下载后用浏览器直接打开，可看“外段/内段”拆分原理、5 条中介评估标准与 `cf-r2` 5 GiB 滑动窗口时序）。

---

## 实测下载速度对比（双服务器柱状图）

我们在**两台网络特征截然不同的国内服务器**上，用同一份公开遥感数据（`Sentinel-2 L2A B04.tif`，**`152.19 MiB`**，源站 AWS `us-west-2`）做了全臂消融实测，并对照真实长期生产链路（`OpenList + Cloudflare` 拉取 GOSAT-2 卫星归档）。**所有成功拉回文件的 SHA-256 与官方源文件逐字节完全一致。**

<p align="center">
  <img src="assets/benchmark-server-a.svg" alt="图 1a：服务器 A（国内常规数据中心）各下载方式实测吞吐对比" width="100%" />
</p>
<p align="center"><sub><b>图 1a｜服务器 A（国内常规数据中心）实测吞吐对比（MiB/s）。</b> 测试对象为公开 Sentinel-2 L2A <code>B04.tif</code>（<code>152.19 MiB</code>，AWS <code>us-west-2</code>）；<code>direct</code> 与 <code>cf-proxy</code> 默认 DNS 在晚高峰均发生停滞/超时；启用自定义域名 + 优选入口 IP 后，零 R2 的 <code>cf-proxy</code> 晚高峰达 <code>22.9 MiB/s</code>、非高峰最高 <code>63.8 MiB/s</code>（所有成功项 SHA-256 逐字节一致）；<code>* OpenList+CF</code> 为 <code>391 MiB</code> GOSAT-2 生产链对照实测。</sub></p>

<p align="center">
  <img src="assets/benchmark-server-b.svg" alt="图 1b：服务器 B（广州受限出口机房）各下载方式实测吞吐对比" width="100%" />
</p>
<p align="center"><sub><b>图 1b｜服务器 B（广州受限出口机房）实测吞吐对比（MiB/s）。</b> 相同 Sentinel-2 测试中 <code>direct</code> 直连与 <code>*.workers.dev</code> 均超时/不可达（<code>0</code>）；所有有域名中转臂均在空载晚高峰顺利拉回并通过 SHA-256 校验（<code>cf-r2</code> <code>4.6 MiB/s</code>，<code>cf-proxy</code> 优选 IP <code>7.4 MiB/s</code>）；<code>* OpenList+CF</code> 柱状展示 <code>4.2+ TiB</code> GOSAT-2 连续生产管线 253 批实测均值（<code>8.9 MiB/s</code>，中位 <code>9.0 MiB/s</code>）与单批峰值（<code>34.9 MiB/s</code>）。</sub></p>

### 实测得出哪些直接影响选型的结论？

1. **纯免费 `cf-proxy` 就能“把下不了变成高速稳定拉回”**：在广州受限出口服务器上，`direct` 直连与 `*.workers.dev` 均超时/不可达（`0 MiB/s`）；切到免费计划 Cloudflare Worker + 自定义域名 + 优选入口 IP 后，零 R2 存储也能稳定跑到 **`7.4 MiB/s`**，而在国内常规机房晚高峰可达 **`22.9 MiB/s`**、非高峰最高 **`63.8 MiB/s`**（全程 Cloudflare 额度消耗 `< 0.5%`，成本 **$0**）。
2. **`*.workers.dev` 在国内多地受限网络不可达，`--edge-race` 入口优选很关键**：无自定义域名时 `*.workers.dev` 在两台机多轮实测全部失败；即便绑定了自定义域名，默认 DNS 在常规机房也曾跌到 `< 0.1 MiB/s`，开启 `--edge-race` / `--resolve-ip` 绕过差节点后立刻恢复数十倍吞吐。
3. **`cf-proxy` 默认比 `cf-r2` 更快、且免开 R2**：`cf-r2` 需要先从源站写入 R2 再回读并即时删除，两段串行实测为 **`4.6–9.5 MiB/s`**；而上游支持 HTTP Range 时，`cf-proxy` 直接流式透传，吞吐高出 **1.6–2.4×**，还不需要开通 R2。
4. **多 TB 科研生产流水线长期可用**：在广州受限机房上运行 `Colab + rclone -> 网盘 -> OpenList + CF -> drill-bit` 流水线，已连续稳定校验落盘 **超过 4.2 TiB（万余个 HDF5 文件）**，253 个大文件切片批次实测均值 **`8.9 MiB/s`**（中位数 `9.0 MiB/s`、单批峰值 **`34.9 MiB/s`**）；常规机房同架构单文件可达 **`43.9 MiB/s`**。
5. **零 CF、零域名也可跑通**：对于手头已有 OneDrive（如高校邮箱版）的研究者，**OneDrive 本身即可直接充当中转站**（`Colab + OneDrive + rclone`，全程不走 Cloudflare、无需自定义域名）。在常规机房直连上游 60 秒超时的同文件实测中，纯 `--relay colab-rclone`（4 并发）仅 **`17.7 s`** 拉回并完成 SHA-256 校验（**`8.6 MiB/s`**）。

完整消融数据、实验命令与晚高峰稳定性记录见 [docs/free-tier-ablation-2026-12.md](docs/free-tier-ablation-2026-12.md)。

---

## 三层模块化架构与自由组合

```text
  [数据源层 Source]         [中转站层 Relay (自由切换/组合)]          [用户端层 Client]
  HTTP(S) 公开直链    ──┬─► cf-proxy     (零 R2 流式 Range 透传，首选) ──┐
  批量 URL / JSON 清单──┼─► cf-r2        (动态分块，逐块释放 R2)       ──┼─► Rust / Python 并发引擎
  Bearer/Cookie 源   ──┼─► openlist     (签名 /api/p/ Range 分块)     ──┤   低速熔断 + .drill-parts 续传
  OpenList / rclone  ──┼─► colab-rclone (OneDrive 直拉或 stage 接力)  ──┤   SHA-256 逐块/整文件校验
                       └─► direct       (无中转多线程直连基线)         ──┘
```

### 按你手头拥有的条件自由组合

| 你的当前资源 | 推荐组合 | 适用场景与特点 |
|---|---|---|
| **免费 CF 账号 + 可托管域名**（**速度首选 · 免绑卡**） | **`cf-proxy`** + `--edge-race` | 部署即用，不经 R2 存储；支持 HTTP Range 并发透传与非 Range 单流透传 |
| **免费 CF 账号 + 可托管域名 + 已开通 R2** | **`cf-r2`** + `--edge-race` | 自动选择块大小，同一次 `pull` 的所有文件默认共用 `5 GiB` 暂存额度，逐块取回后发出 `DELETE` |
| **有 Google Colab + OneDrive（零 CF / 零域名）** | **`colab-rclone`** (`stage` → `pull`) | **OneDrive 本身自带国内可直连边缘，直接充当中转站**，全程不用 Cloudflare、域名或 OpenList；同文件实测 **`8.6 MiB/s`**，若直连波动可随时将下半段换插为 `openlist` |
| **有 Google Colab + Google Drive / 受限网络** | **`colab-rclone`** (`stage`) → **`openlist`** (`pull`) | 适合上百 GB 到数 TB 数据异步转存；先在海外高带宽写入网盘，再经 OpenList+CF 断点回拉 |
| **已有 OpenList + 自定义 CF 域名** | **`openlist`** | 列出目录、获取同源签名直链后多并发分块回拉 |
| **源站本就国内友好 / 已在海外服务器运行** | **`direct`** | 零云端依赖，直接享受多线程分块、文件锁、低速熔断、断点续传与 SHA-256 校验 |
| **“我什么都没有，但是想要毕业”** | **第 1 步 `direct` → 第 2 步 `cf-proxy` 或 `colab-rclone`** | ① 先直接用本地 `drill pull --relay direct`（带低速熔断与断点续传，先试试能不能稳下）；② 若直连断流/超时，再只需凑 **1 个免费 CF 账号 + 1 个支持改 NS 托管到 CF 的免费域名**（按 [Worker 部署指南](relays/cf-worker/README.md) 5 分钟搭好免绑卡 `cf-proxy`），或使用免费 Google Colab + 教育/个人网盘走 [Colab+rclone 两阶段路线](relays/colab-rclone/README.md) |
| **只有免费 CF 账号（完全没有域名）** | `*.workers.dev`（仅限海外/非受限网） | 实测在国内多地受限网络超时不可达，建议补全可控自定义域名 |

> **关于“免费域名”与“R2 银行卡”的中立说明**
> - **关于 Cloudflare 可托管域名**：需要满足“位于公共后缀列表（PSL）内、且支持将 NS 域名服务器修改为 Cloudflare 分配的地址”。**本项目不做任何具体域名服务商或后缀推荐**——建议自行到 **Bilibili** 搜索关键词 **`cloudflare托管`**、**`免费域名`**，参考最新实测可用的获取方法。
> - **关于开通 R2 所需的银行卡**：开通 Cloudflare R2 通常需要绑定国际信用卡以完成账号验证（信用卡注册或申请本身通常免费，R2 免费层每月提供 10 GB 存储、100 万次 Class A / 1000 万次 Class B 操作且免出流量费）。**本项目不做任何办卡或消费建议**；即使不绑卡、不开通 R2，也完全可以使用默认零 R2 的 **`cf-proxy`** 模式（且实测下载速度更快）。

### 典型场景：Google Earth Engine (GEE) 两种下载方式参考建议

> **说明**：以下两种对接路径仅为结合常见 GEE 使用习惯整理的**参考建议**，并非唯一或强制做法；你完全可以按自己的 GEE 导出配额、本地网络和网盘条件自由选用或组合。

1. **思路 A：GEE 直接下载（`getDownloadURL` / `geemap` / `computePixels` 或 GCS 导出直链）**
   - 直接由用户端跨洋拉取，**比较考验本地国际带宽与网络稳定性**，且常受单次直链体积上限约束（多需切片后批量拿到临时 URL）。
   - **参考接法**：可将直链或切片 URL 列表交给 **`--relay cf-proxy` + 自定义域名 + `--edge-race`**（零 R2、免绑卡），把跨洋抓包分担给海外 CF 边缘节点，本机获得并发分块、低速熔断与断点续传能力。

2. **思路 B：GEE 导出到 Google Drive（`Export.image.toDrive` / `Export.table.toDrive`，大批量影像常见方案）**
   - GEE 云端会在 Google 内部把几十 GB 至数 TB 的 GeoTIFF 写入你的 Google Drive——**等于 GEE 已经代为完成了两阶段里的 `stage`（入盘）步骤**，不再需要再用 Colab 搬运一次。
   - **为什么推荐走 `OpenList + CF 自定义域名`**：浏览器直接从 Google Drive 下载大文件常走单连接、易在百 MB/数 GB 处断流；如你手头已有 OpenList（挂载 Google Drive 并绑定自定义 CF 域名），经 **`drill list` + `drill pull --relay openlist --edge-race`** 以 `128 MiB` 分块并发断点回拉通常较快，复用的就是上文 **4.2+ TiB GOSAT-2 生产链同款下半段通道**（实测广州受限机长期均值 `8.9 MiB/s` / 峰值 `34.9 MiB/s`，常规机房 `43.9 MiB/s`）：
     ```bash
     # 1) 先核对 Google Drive 在 OpenList 中的挂载目录，避免猜路径
     drill list --base-url https://your-openlist.example.com --password-file ~/.config/drill-bit/openlist.pass --path '/gdrive/GEE_Exports'

     # 2) 按真实路径高并发分块断点拉回本地并校验 SHA-256
     drill pull --relay openlist --base-url https://your-openlist.example.com --password-file ~/.config/drill-bit/openlist.pass --edge-race --target '/gdrive/GEE_Exports/sentinel2_composite.tif' --output ./downloads/sentinel2_composite.tif
     ```
   - *退路*：暂未搭建 OpenList 实例时，也可在本机配合已授权的 `rclone` 远端走 `--relay colab-rclone --rclone-remote gdrive:GEE_Exports` 直接回拉。

---

## 3 分钟快速上手

以下示例适用于 **0.4.0**。先用 `drill --version` 核对版本。Python 和 Rust 都能读取同一份下载清单和断点。

### 先用 2.06 MiB 数据跑通下载和验收

[示例清单](examples/sentinel-2-small.json) 包含同景 Sentinel-2 的 AOT、SCL 和 WVP 三份 GeoTIFF。清单中的 SHA-256 来自项目实测，用于复现这份样本。若上游重新处理过影像，请先确认版本。

```bash
python3 scripts/drill.py pull --relay direct --list examples/sentinel-2-small.json \
  --out-dir ./downloads --file-concurrency 2 --require-sha256 --skip-existing
python3 scripts/drill.py verify --list examples/sentinel-2-small.json \
  --out-dir ./downloads --require-sha256
```

验收通过时 `checked` 和 `passed` 都是 3，`failed` 和 `source_failures` 都是 0。

### 用一份较大的影像试断点续传

在仓库根目录执行以下命令即可直连公开样本，不需要配置中转站。大小和摘要来自仓库的 [Sentinel-2 基准记录](docs/free-tier-ablation-2026-12.md)。

```bash
mkdir -p downloads
python3 scripts/drill.py pull --relay direct \
  'https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif' \
  --output downloads/B04.tif --skip-existing \
  --expected-size 159576011 \
  --expected-sha256 a2007842ca7d0864c201081f2a5512934d43a243c9664153805fac49828f660b
```

中断后可重跑原命令。完整文件只有通过指定的大小、SHA-256 校验才会出现在目标路径。已有文件在 `--skip-existing` 下也要通过同样的检查。源站更新后如摘要不符，应先确认新版本的可信摘要。

### 第一步：安装 `drill` 客户端（三选一）

#### 方式 A：一行脚本安装预编译 Rust 二进制（推荐主力，免配环境）
支持 **Linux (`x86_64` / `aarch64`)**、**macOS (`arm64` / `x86_64`)** 与 **Windows (`x86_64`)**，自带 `SHA-256` 校验：

- **Linux / macOS**（装至 `~/.local/bin/drill`）：
  ```bash
  curl -fsSL https://raw.githubusercontent.com/wst-ki/drill-bit/main/scripts/install.sh | sh
  ```
- **Windows PowerShell**（装至 `%LOCALAPPDATA%\drill-bit\bin\drill.exe`，可加 `-AddToPath` 自动写入用户环境变量）：
  ```powershell
  irm https://raw.githubusercontent.com/wst-ki/drill-bit/main/scripts/install.ps1 | iex
  ```
**离线安装**可以从 [GitHub Releases](https://github.com/wst-ki/drill-bit/releases) 下载对应平台的归档和同一版本的 `SHA256SUMS.txt`，一起放进 `packages` 目录。在源码根目录执行对应的命令，安装脚本会先核对 SHA-256。

```bash
sh scripts/install.sh --version v0.4.0 --from-dir ./packages
```

```powershell
.\scripts\install.ps1 -Version v0.4.0 -FromDir .\packages
```

#### 方式 B：从源码编译 Rust 原生客户端（纯 `rustls`，不依赖系统 OpenSSL）
```bash
git clone https://github.com/wst-ki/drill-bit.git
cd drill-bit/rust && cargo build --locked --release
mkdir -p ~/.local/bin && ln -sfn "$PWD/target/release/drill" ~/.local/bin/drill
```

#### 方式 C：Python 3.9+ 客户端（无第三方运行依赖）
可从 [GitHub Releases](https://github.com/wst-ki/drill-bit/releases) 获取通用 Wheel，在独立环境里安装并检查版本。

```bash
python -m pip install --no-deps ./drill_bit-0.4.0-py3-none-any.whl
drill --version
```

无需编译，推荐环境自带 `curl >= 8.4.0`。缺少时自动回退到标准库 HTTP。可把下文的 `drill` 替换为 `python3 scripts/drill.py`，也可在仓库根目录用 `uv tool install .` 安装带配置模板和 Colab 脚本的命令行工具。
```bash
python3 scripts/drill.py --version
```

---

### 第二步：部署你自己的中转站（零 Node.js 网页部署或一键按钮）

无需安装 Node.js 或 `wrangler`，点击下方按钮或在浏览器复制 [worker.bundle.js](relays/cf-worker/worker.bundle.js) 即可完成免 R2 的 `cf-proxy` 部署（完整 4 步图文说明见 [relays/cf-worker/README.md](relays/cf-worker/README.md)）：

- **一键部署按钮**：<a href="https://deploy.workers.cloudflare.com/?url=https://github.com/wst-ki/drill-bit/tree/main/relays/cf-worker/quick-deploy"><img src="https://deploy.workers.cloudflare.com/button" alt="Deploy to Cloudflare" /></a>（部署后在 Settings 添加 Secret `TRANSIT_TOKEN` 并绑定自定义域名）
- **网页粘贴**：打开 `relays/cf-worker/worker.bundle.js` → 复制到 Cloudflare Workers 编辑器 → Deploy → 配置 `TRANSIT_TOKEN` 与自定义域名
- **命令行方式**（可选）：
  ```bash
  cd relays/cf-worker
  cp wrangler.jsonc.example wrangler.jsonc
  npx wrangler deploy
  npx wrangler secret put TRANSIT_TOKEN
  ```

### 第三步：运行 `drill setup` 配置向导，之后只需一行 `drill pull <URL>`

```bash
# 3 问交互向导：自动创建 ~/.config/drill-bit/config.json（0600）与独立 transit.token（0600，绝不嵌入 config.json）
drill setup

# 日常拉取简化为一行（自动加载默认配置、edge-race 优选 Top-3 故障切换池、单文件偏移直写 1x 磁盘与 TTY 实时进度条）
drill pull 'https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif'
```

---

### 进阶命令与实战

#### 0. 一键体检网络、Worker 鉴权与推荐路线（`drill doctor`）
```bash
# 不确定当前网络适合直连、cf-proxy 还是 OpenList？先跑一次体检：
drill doctor --worker-url https://your-worker.example.com --cf-token-file ~/.config/drill-bit/transit.token
# 给 AI Agent 或脚本解析时可加 --json，跳过外网测试可加 --skip-direct
```

#### 1. 优选 CF 入口 IP 与故障切换（`edge-check` / `--edge-race`）
```bash
# 两阶段优选：先并发探 /health 筛 RTT，再对前 3 个节点做 1 MiB /probe 微测速（老版 Worker 自动回退 RTT）
drill edge-check --base-url https://your-worker.example.com --cf-token-file ~/.config/drill-bit/transit.token

# pull 时启用 --edge-race 会自动保留 Top-3 可用边缘 IP 故障切换池；某块遇低速停滞/断流自动切备用 IP 重试并保留块内 Range 进度
drill pull \
  --relay cf-proxy \
  --worker-url https://your-worker.example.com \
  --cf-token-file ~/.config/drill-bit/transit.token \
  --edge-race \
  --target 'https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif' \
  --output ./downloads/B04.tif
```
**断点如何接续**

- 默认 `--storage-mode auto` 在 `.<文件名>.drill-parts/data.downloading` 中按偏移直写，数据区约占一份文件大小。`--chunk-mib auto` 优先沿用断点里的分块大小。旧版 `000000.part` 也能续传，合并时需要额外空间。
- `direct`、`cf-proxy` 和 `openlist` 优先固定强 ETag，其次使用 Last-Modified。每块都要匹配版本和确切的 Content-Range。源站没有这些字段时，建议提供数据发布方的 SHA-256。时间戳无法区分所有同秒变更。
- OpenList 会用同源签名链接探测实际的 Range 支持情况，对照目录给出的大小，交付前再确认大小和修改时间。签名链接不写入断点。
- 连接中断后，直写模式可保留块内偏移及其 SHA-256。恢复时，如果前缀摘要缺失或不符，就从该块开头重传。已有旧数据却没有版本记录、而本次探测获得了版本时，请提供可信的整文件摘要或使用新路径。源版本冲突时会保留断点。
- 如果某次下载要求整文件摘要，断点会记录 `requires_sha256`。重跑时也要传入可信摘要。修正填错的摘要后可以直接复用已下载的块。
- 按一次 Ctrl+C 会停止派发分块，等待在途分块收尾后以 `130` 退出。请等进程退出再重跑。强制终止可能留下未清理的 R2 对象。
- `--retries` 对分块及 `direct`、`cf-proxy`、`openlist` 的拉取探测和单流 GET 生效。源站不支持 Range 时，单流重试会从头开始。已有分块断点时，单流和 rclone 不能接管原输出路径，请恢复分块下载或使用新路径。R2 暂存按整块重试。
- 交付依赖目标文件系统支持不覆盖已有文件的原子重命名或硬链接。无法安全交付时会报错。Linux、macOS 上断点目录需归当前用户所有且仅本人可访问。

#### 2. 先探测大小与 Range 支持，或访问需要鉴权的数据源（如 NASA Earthdata / 私有仓库）
```bash
drill probe \
  --relay cf-proxy \
  --worker-url https://your-worker.example.com \
  --cf-token-file ~/.config/drill-bit/transit.token \
  --edge-race \
  --upstream-bearer-file ~/.config/drill-bit/earthdata.token \
  --target 'https://example.org/protected/scene.hdf5'
```
同时支持 `--upstream-bearer-env`、`--upstream-cookie-file` 与多组 `--upstream-header`。

#### 3. 批量下载、失败重试与离线验收

有可信摘要时，可使用 JSON 清单。将下例保存为 `scene.json`。示例摘要来自本仓库的基准记录。每个文件占一项，`size` 按字节计，`output_name` 只填文件名。

```json
{
  "items": [
    {
      "url": "https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif",
      "output_name": "B04.tif",
      "size": 159576011,
      "sha256": "a2007842ca7d0864c201081f2a5512934d43a243c9664153805fac49828f660b"
    }
  ]
}
```

```bash
drill pull --relay direct --list scene.json --out-dir ./downloads \
  --require-sha256 --skip-existing --continue-on-error > pull.json

# 断网后也能复核原清单。文件搬家后只需调整 --out-dir
drill verify --list scene.json --out-dir ./downloads --require-sha256
drill verify --list pull.json --out-dir ./downloads --require-sha256
```

- `pull --require-sha256` 会在传输前检查每一项是否有摘要。单目标可直接用 `--expected-size` 和 `--expected-sha256`，与清单冲突时停止。
- Windows 和 macOS 的批量下载与校验会一起检查仅大小写不同的输出名，例如 `A.tif` 和 `a.tif`。为避免两条记录指向同一文件，请为它们指定不同的 `output_name`。这条保守规则也适用于这两个系统上区分大小写的卷。
- `--skip-existing` 按清单核对大小和摘要。两项都没有时只检查远端大小，结果标记为 `remote-size`。相同大小不能排除内容不同。
- `verify --list` 支持输入清单、`staged_manifest.json` 和单文件或批量 `pull` 的 JSON 报告。读取报告时只保留输出文件名，支持 Windows 与 Unix 路径。用报告可以查出下载后发生的改动。若要证明文件与源数据一致，需要对照可信的原始摘要。
- `verify` 返回的 `failed` 是本地校验失败数，`source_failures` 包含转存未完成项和报告中的下载失败项。两者同时为零才通过。清单中只有 URL、没有大小或摘要的项无法离线验收。
- 上游清单含 `incomplete_count` 未完成项时，`probe` 会报告缺项并返回 `1`，`stage` 拒绝用部分结果重建计划。`pull` 默认在联网前停止。显式传 `--continue-on-error` 可取回已确认项，报告仍保留缺项数量，退出码为 `1`。

纯文本 `urls.txt` 也可用于批量下载，每行一个 URL。以下示例使用已配置的 Worker。

```bash
# 两个文件共用最多 8 个分块传输名额
drill pull \
  --relay cf-proxy \
  --worker-url https://your-worker.example.com \
  --cf-token-file ~/.config/drill-bit/transit.token \
  --concurrency 8 \
  --file-concurrency 2 \
  --skip-existing \
  --list urls.txt \
  --out-dir ./downloads \
  --continue-on-error

# 仅重试本次下载失败的条目。文件名以报告里的 failed_manifest 为准
drill pull --relay cf-proxy --worker-url https://your-worker.example.com \
  --cf-token-file ~/.config/drill-bit/transit.token \
  --list ./downloads/failed_manifest.json --out-dir ./downloads --skip-existing

# 独立校验本地已有文件的大小与 SHA-256
drill verify --file ./downloads/B04.tif \
  --expected-sha256 a2007842ca7d0864c201081f2a5512934d43a243c9664153805fac49828f660b
```
默认失败清单重名时自动使用 `failed_manifest.1.json` 等新文件。自定义 `--failed-manifest` 需指定未使用的路径。补齐后用**原始完整清单**验收全批。

> 长时间通过 SSH 在 Linux 主机运行时，可用 `setsid` 并指定凭据文件。将 JSON 报告与进度日志分开保存，便于离线校验。
> ```bash
> setsid drill pull ... --cf-token-file ~/.config/drill-bit/transit.token < /dev/null > pull.json 2> drill.log &
> ```

#### 4. 零 CF 纯 OneDrive 中转（含 `Open in Colab` 工作台）、R2 分块缓冲与 OpenList 两阶段
- **零 CF / 零域名（OneDrive 直接作中转站）**：推荐直接点击 <a href="https://colab.research.google.com/github/wst-ki/drill-bit/blob/main/relays/colab-rclone/drill_stage.ipynb"><img src="https://colab.research.google.com/assets/colab-badge.svg" alt="Open In Colab" height="18" /></a> 打开 [drill_stage.ipynb](relays/colab-rclone/drill_stage.ipynb) 完成断点滚动转存（支持 `--skip-existing`、`--sync-remote-manifest`、`--continue-on-error` 与小文件防 429 的 `--pack-tar`），再回到本机直拉并校验 SHA-256：
  ```bash
  drill stage --list urls.txt --rclone-remote onedrive:staging --out-dir ./stage-bundle
  # 在 Colab 用包内的 stage_plan.json 和 drill_stage.py 完成转存，取回 staged_manifest.json
  drill pull --relay colab-rclone --list staged_manifest.json --out-dir ./downloads --require-sha256
  drill verify --list staged_manifest.json --out-dir ./downloads --require-sha256
  ```
- **切换 `cf-r2`**。配置 [Worker 的 R2 绑定和对象过期规则](relays/cf-worker/README.md)，将 `--relay cf-proxy` 改为 `--relay cf-r2`。`--max-inflight-gib` 默认值为 `5`，只约束这次拉取，另需考虑其他进程和历史残留对象。
- **Colab + rclone + OpenList（适合 Google Drive 或受限出口）**：运行 `drill stage --list urls.txt --rclone-remote gdrive:staging --openlist-prefix /gdrive/staging --out-dir ./stage-bundle` 生成转存包，详见 [relays/colab-rclone/README.md](relays/colab-rclone/README.md)。

#### 5. 初始化本地配置文件（可选，免去每次重复传参）

`setup` 和 `init-config` 会保留现有目录权限。在 Unix 上，新建配置和凭据文件仅本人可读写。默认不会替换已有配置或同目录的凭据，如需更新请先核对输出目录及 `transit.token`、`openlist.pass`，再使用 `--force`。
```bash
drill init-config
# 默认生成在 ~/.config/drill-bit/config.json（模板不含任何真实密码或令牌）
```

---

## 作为 AI Agent Skill 一键接入

如果你日常使用 **Claude Code / Codex / OpenCode / Antigravity** 等编程 Agent，可以直接把本仓库接入为全局 Skill（核心说明在 [SKILL.md](SKILL.md)）：

```bash
git clone https://github.com/wst-ki/drill-bit.git ~/.local/share/drill-bit
mkdir -p ~/.agents/skills ~/.codex/skills
ln -sfn ~/.local/share/drill-bit ~/.agents/skills/drill-bit
ln -sfn ~/.local/share/drill-bit ~/.codex/skills/drill-bit
```
接入后直接对 Agent 说例如：*“用 drill-bit 检查这套 Sentinel-2 链接清单，并用我的 cf-proxy 中转断点拉回 ./data 目录”*，Agent 会自动按 `edge-check → probe → pull → verify` 的安全规范执行。

---

## 目录导航

```text
drill-bit/
├── SKILL.md                    # AI Agent Skill 规范入口
├── assets/
│   ├── logo.svg                # 构成主义科研钻头徽标
│   ├── bilibili-cover.jpg      # B 站 4K 原理详解视频封面（点击直达）
│   ├── benchmark-server-a.svg  # 服务器 A（国内常规机房）实测柱状图
│   └── benchmark-server-b.svg  # 服务器 B（广州受限出口）实测柱状图
├── benchmarks/                 # 零 IP / 零凭据模块化公开消融实验套件（内核/Colab/OneDrive/CF/跨机）
├── docs/
│   ├── relay-principles.html   # 离线单页交互式原理与选型图解
│   └── free-tier-ablation-2026-12.md # 完整双机消融实验与 4.2+ TiB 生产实测报告
├── drill_bit/                  # 零第三方依赖 Python 3.9+ 模块化客户端（curl/stdlib）
├── rust/                       # 原生 Rust CLI（drill，与 Python 共用协议与断点）
├── relays/
│   ├── cf-worker/              # Cloudflare Worker 模板（默认零 R2 免绑卡，可选开 R2）
│   └── colab-rclone/           # Colab + rclone 两阶段 stage 脚本与指南
├── scripts/
│   ├── install.sh              # Linux/macOS 一键安装预编译 Rust 客户端（SHA-256 校验）
│   ├── install.ps1             # Windows PowerShell 一键安装预编译 drill.exe
│   ├── drill.py                # 零安装 Python 单命令启动器
│   └── check_public_hygiene.py # 公开仓脱敏与密钥检查守卫
└── tests/                      # 离线单元测试
```

---

## 安全、隐私与合规声明

- **妥善保管运行文件**。源地址可能带签名。清单、报告、断点、日志和转存包可能包含完整地址、路径和错误详情，请使用私有目录。公开分享前手动脱敏，可用 [scripts/check_public_hygiene.py](scripts/check_public_hygiene.py) 辅助检查。部署 Worker 时请限制 `ALLOWED_HOSTS` 并保管好中转令牌。
- **仅限合法用途**：`drill-bit` 仅用于公开科研数据集及用户合法已授权数据的传输归档；请严格遵守数据源平台、Cloudflare、Google Colab 及网盘服务商的服务条款，严禁用于未授权访问或开放代理服务。

## 离线测试与自检

```bash
(cd rust && cargo test --locked)
DRILL_RUST_BIN="$PWD/rust/target/debug/drill" uv run python -m unittest discover -s tests -v
uv run python scripts/check_public_hygiene.py --check-git-identity

# 本地 workerd / R2 模拟环境，首次安装开发依赖需要联网
(cd relays/cf-worker && npm ci && npm run check && npm run check:bundle && npm test && \
  DRILL_RUST_BIN="../../rust/target/debug/drill" npm run test:runtime)
```

## License

[MIT](LICENSE)
