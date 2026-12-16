<p align="center">
  <img src="assets/logo.svg" alt="drill-bit logo" width="120" height="120" />
</p>

# drill-bit（钻头）

> 面向国内科研与遥感用户的模块化大规模数据获取框架与 Agent Skill：无需传统 VPN，自由组合 **Cloudflare Workers / R2**、**自定义域名**、**OpenList** 与 **Colab + rclone**，用统一流程实现断点续传与校验下载。

## 为什么需要 drill-bit

国内研究环境直接从海外公开数据源（或已授权科研归档）下载 GB/TB 级遥感影像与数据集时，常遇到单连接限速、跨国断流或各用户手头基础设施不一致的问题：
- 有的用户只有一个免费 Cloudflare 账号和域名（甚至未开通需要绑卡的 R2）；
- 有的用户已经搭好了 OpenList 或拥有 OneDrive / Google Drive + Colab；
- 有的用户希望用 AI Agent（Claude Code / Codex / OpenCode / Antigravity）按统一规范批量拉取。

`drill-bit` 将流程拆成 **数据源层 → 中转站层 → 用户端层**，屏蔽底层差异，让不同条件的用户共用同一套探测、拉取、断点续传与 SHA-256 核验契约。

> **原理图解**：仓库提供了一页独立的交互式原理与选型图解 [docs/relay-principles.html](docs/relay-principles.html)（下载后用浏览器直接打开，可查看“外段/内段”拆分原理、5 条中介评估标准与 `cf-r2` 5 GiB 滑动窗口时序）。

## 三层模块化架构

```text
  [数据源层 Source]        [中转站层 Relay (可切换/两阶段)]        [用户端层 Client]
  HTTP(S) 直链       ──┬─► cf-r2      (128 MiB/块, 峰值<=5 GiB, 即删) ──┐
  URL 批量清单       ──┼─► cf-proxy   (Worker Range 透传, 零 R2)      ──┼─► 本地并发落盘
  带鉴权源(Token/Cookie)─┼─► openlist (签名 /api/p/ 分块)             ──┤   断点续传 .drill-parts
  OpenList 挂载路径   ──┴─► colab-rclone (stage 写入网盘 → pull 拉回) ──┘   SHA-256 & 大小校验
```

### 面向不同资源的选型指南

| 你的可用资源 | 选用模块 | 说明 |
|---|---|---|
| 免费 CF 账号 + 可托管域名（**速度首选**） | **`cf-proxy` + `--resolve-ip`** | 仅用 Worker 做流式 Range 透传，零 R2 存储、免绑卡；实测配合 `--resolve-ip` 跑出 `28.5 MiB/s`（`128 MiB × 8` 达 `40.7 MiB/s`） |
| 免费 CF 账号 + 可托管域名 + 已开 R2 | **`cf-r2`** | 128 MiB 分块滑动窗口，**R2 峰值驻留默认 ≤ 5 GiB**，消费即删；因经 R2 两段串行吞吐低于 `cf-proxy`（实测 `3.5 MiB/s`），适合需要 R2 缓冲的场景 |
| 仅有免费 CF 账号（无域名） | `*.workers.dev`（退路） | 实测在大陆与香港受限网络均不可达（`curl 28` / `HTTP 000`），仅限非受限网络或验证环境 |
| Colab + OneDrive / Google Drive | **`colab-rclone`** + **`openlist`** | 先跑 `stage` 在 Colab 用 `rclone` 把数据写入网盘，再由本地 `pull` 经 OpenList + CF 域名拉回（已有生产链实测 `43.9 MiB/s`） |
| 已有 OpenList 实例 | **`openlist`** | 兼容 OpenList `/api/fs/get`、`/api/fs/list` 与同源签名直链分块下载 |
| 源站本就高速 / 海外主机 | **`direct`** | 无中转直连，保留并发分块、锁保护、断点续传与 SHA-256 校验 |

> **关于 Cloudflare 域名与优选入口**：`*.workers.dev` 与 `*.r2.dev` 在受限网络下实测不可用，建议准备 **1 个可由 Cloudflare DNS 完整托管（位于公共后缀列表 PSL 内、可修改 NS）的自有域名或合规免费二级域名**；且 CF 默认 DNS 易落到低速节点，强烈建议配合 `--resolve-ip` 指定边缘入口 IP。实测数据详见 [docs/free-tier-ablation-2026-12.md](docs/free-tier-ablation-2026-12.md)。

## 目录结构

```text
drill-bit/
├── SKILL.md                    # 独立 Agent Skill 入口说明
├── drill_bit/                  # 零第三方依赖 Python 模块化包（零编译退路）
│   ├── cli.py                  # probe / edge-check / stage / pull / inspect / list / verify / init-config
│   ├── client.py               # curl 8.4+（优先）与标准库 fallback、低速熔断、断点续传、SHA-256
│   ├── edge.py                 # Cloudflare 公共 anycast IP 测速与 --edge-race 自动优选
│   ├── source.py               # URL / 批量清单解析与鉴权头装配
│   ├── manifest.py             # stage ↔ pull 统一清单契约
│   └── relays/                 # direct / cf_proxy / cf_r2 / openlist / colab_rclone
├── rust/                       # 原生 Rust CLI（单一静态/独立二进制 `drill`，与 Python 版共用断点协议）
│   ├── Cargo.toml
│   ├── src/                    # tokio + reqwest(rustls) + sha2 异步并发引擎
│   └── tests/                  # 离线集成测试
├── relays/
│   ├── cf-worker/              # 可一键部署的 Cloudflare Worker + R2 模板
│   └── colab-rclone/           # Colab + rclone 标准化 stage 脚本与说明
├── scripts/
│   ├── drill.py                # 零安装单命令启动器
│   └── check_public_hygiene.py # 公开仓脱敏与密钥检查守卫
└── tests/                      # 离线单元测试（不依赖外网即可验证）
```

## 快速开始

### 1. 运行方式选择（Rust 原生主力 vs Python 零编译退路）
- **Rust 原生二进制 `drill`（推荐主力）**：单文件异步客户端（`reqwest` + `rustls` + `tokio`），无需 `curl 8.4+` 环境，适合科研服务器/高频大批量拉取：
  ```bash
  cd rust && cargo build --release
  # 产物位于 rust/target/release/drill（可拷入 ~/.local/bin/drill），子命令与 Python 版完全一致
  ```
- **Python 3.9+ 零编译版（`scripts/drill.py`）**：零第三方 Python 依赖，推荐搭配 **curl 8.4.0+**（缺少时自动回退标准库 HTTP），适合免编译临时服务器或 Colab 环境。
- 两者共用同一套 `config.json`、`staged_manifest.json` 与 `.drill-parts/state.json` 断点格式，可无缝互相续传。
- 仅在使用 `colab-rclone` 本地直拉时按需安装 `rclone`。

### 2. 部署 Cloudflare Worker 中转站（可选，走 `cf-r2` / `cf-proxy` 时需要）

进入 [relays/cf-worker](relays/cf-worker)：
```bash
cp wrangler.jsonc.example wrangler.jsonc
# 1) 在 wrangler.jsonc 中将 your-worker.example.com 改为你托管在 Cloudflare 的域名
# 2) 创建 R2 桶（建议同时在 CF 控制台为该桶配置 1 天自动过期生命周期规则作兜底）
npx wrangler r2 bucket create drill-bit-transit
# 3) 部署并注入访问令牌（不要把令牌写入配置文件）
npx wrangler deploy
npx wrangler secret put TRANSIT_TOKEN
```

### 3. 本地使用示例

**初始化本地配置（可选）：**
```bash
python3 scripts/drill.py init-config
```

**快速测速并自动优选入口 IP（推荐在首次部署后运行）：**
```bash
# 先独立筛查延迟最低的 CF 入口 IP
python3 scripts/drill.py edge-check --base-url https://your-worker.example.com

# 或直接在 probe / pull 时传 --edge-race 自动测速并绑定最优 IP
python3 scripts/drill.py pull \
  --relay cf-proxy \
  --worker-url https://your-worker.example.com \
  --edge-race \
  --target 'https://example.org/remote-sensing/sample.tif' \
  --output ./downloads/sample.tif
```

**探测目标并拉取（推荐速度首选 `cf-proxy` + 自定义域名 + `--resolve-ip`）：**
```bash
export DRILL_CF_TOKEN="your-long-random-token"

python3 scripts/drill.py probe \
  --relay cf-proxy \
  --worker-url https://your-worker.example.com \
  --resolve-ip <CF_EDGE_IP> \
  --target 'https://example.org/remote-sensing/sample.tif'

# 默认 128 MiB × 4 并发；带宽充裕时可尝试 --concurrency 8（并发 >=16 可能反降）
python3 scripts/drill.py pull \
  --relay cf-proxy \
  --worker-url https://your-worker.example.com \
  --resolve-ip <CF_EDGE_IP> \
  --target 'https://example.org/remote-sensing/sample.tif' \
  --output ./downloads/sample.tif
```

**需要 R2 分块缓冲时，切换到 `cf-r2`（默认 128 MiB 分块、R2 峰值 ≤ 5 GiB、消费即删）：**
```bash
python3 scripts/drill.py pull \
  --relay cf-r2 \
  --worker-url https://your-worker.example.com \
  --resolve-ip <CF_EDGE_IP> \
  --target 'https://example.org/remote-sensing/sample.tif' \
  --output ./downloads/sample.tif
```

> **后台长任务与断点防挂死提示**：客户端默认内置低速熔断（`--low-speed-limit 1024 --low-speed-time 30`）防止静默断流假死；远程 SSH 后台跑长任务时，请使用 `setsid python3 scripts/drill.py pull ... --cf-token-file ~/.config/drill-bit/transit.token < /dev/null > drill.log 2>&1 &`，避免使用 `nohup` 或 `--cf-token-stdin` 因 SSH 会话断开导致中断或读空凭据。

**Colab + rclone 两阶段中转（详见 [relays/colab-rclone/README.md](relays/colab-rclone/README.md)）：**
```bash
# 1) 本机生成 Colab 转存包
python3 scripts/drill.py stage \
  --list urls.txt \
  --rclone-remote onedrive:remote-sensing-staging \
  --openlist-prefix /onedrive/remote-sensing-staging \
  --out-dir ./stage-bundle

# 2) 在 Colab 运行 stage-bundle 中的 drill_stage.py 生成 staged_manifest.json
# 3) 回到本地经 OpenList + CF 域名拉取并校验 SHA-256
python3 scripts/drill.py pull \
  --relay openlist \
  --base-url https://your-openlist.example.com \
  --password-file ~/.config/drill-bit/openlist.pass \
  --list staged_manifest.json \
  --out-dir ./downloads
```

## 安全与合规声明

- 本项目**不包含任何私人域名、优选 IP、服务器节点、账号或凭据**；`cf-worker` 模板默认启用常量时间 Bearer Token 校验、`ALLOWED_HOSTS` 域名规则与内网/回环/元数据 IP SSRF 拦截。
- 本工具仅用于**合法公开科研数据集及用户已获得访问授权的数据**传输，使用时请严格遵守各数据源平台、Cloudflare、Google Colab 及云盘服务商的使用条款。

## 开发测试与脱敏自检

```bash
uv run python -m unittest discover -s tests -v
uv run python scripts/check_public_hygiene.py --check-git-identity
```

## License

[MIT](LICENSE)
