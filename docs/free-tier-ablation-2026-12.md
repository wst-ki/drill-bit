# drill-bit 免费路线消融实验报告（2026-12-16）

> **一句话结论**：纯免费组合（Cloudflare Free 账号 + 免费二级域 + Workers 免费计划 + R2 免费层 + cf-proxy 纯透传）在两台国际连通性受限的服务器上，把"完全下载不了"变成"稳定可下载"，最好情形 152 MiB 文件 5.3 秒（约 28.5 MiB/s）；全程实际成本 **0 元**。两个关键前提被实测确认为硬性条件：**① 国内/受限网络下 `*.workers.dev` 完全不可用，自定义域名不是可选项；② Cloudflare 默认解析可能落到极差边缘 IP，`--resolve-ip` 优选可带来约 75 倍吞吐差距**。

## 1. 实验目的与设计 / Purpose

验证 drill-bit 三层架构中"**中转站层**"在**零付费**前提下的真实能力边界，通过消融法逐个隔离以下变量的贡献：

| 消融维度 | 对照组 |
|---|---|
| 有无中转 | `direct` 直连 vs 任意中转 |
| 有无自有域名 | `*.workers.dev` vs 自定义域（同一 Worker 双入口） |
| 有无 R2 | `cf-proxy`（纯透传，零存储） vs `cf-r2`（R2 两段中转） |
| 引擎参数 | 分块 64/128/256 MiB × 并发 4/8/16 |

统一指标：端到端墙钟时间、`download_seconds`、SHA-256 校验、断流/断点续传行为、免费额度消耗。

**测试时间**：2026-12-16 15:30–19:39 UTC。**drill-bit 版本**：commit `7276dd9`。全文吞吐单位统一为 MiB/s（1 MiB = 1,048,576 字节）。

## 2. 环境与素材 / Setup

### 2.1 中转站（Cloudflare Free）

- **Worker**：`relays/cf-worker` 模板一次部署，双入口：
  - `<worker>.<account>.workers.dev`（免费退路）
  - `<custom-domain>`（免费二级域托管的 CF Free Zone，Full zone，`A` 记录未配，仅 Worker custom domain）
- **鉴权**：Bearer `TRANSIT_TOKEN`（secret 注入，Worker 端常量时间比较）；未授权请求实测返回 `401`。
- **R2**：专用桶（免费层 10 GB），仅 `cf-r2` 臂使用；滑动窗口峰值驻留上限 5 GiB，分块消费后立即删除。
- **额度基线**：Workers Free（10 万请求/天、CPU 10 ms/请求）；R2 免费层（10 GB 存储、Class A 100 万/月、Class B 1000 万/月）。

### 2.2 执行机（代表两类典型用户）

| 代号 | 环境 | 网络特征（实测） |
|---|---|---|
| 机器 A | 国内常规数据中心服务器 | 到 AWS us-west-2 直连非高峰约 6.6 MiB/s（晚高峰易停滞熔断）；到欧洲个别源站不通 |
| 机器 B | 中国广州·国际出口高度受限机房 | GitHub 克隆 4 分钟仅 124 KB；直连 us-west-2 200 秒超时 / 停滞熔断 |

### 2.3 数据对象（全部公开、无需凭据、支持 HTTP 206 Range）

| 代号 | 对象 | 大小 | 源站 |
|---|---|---|---|
| T1 | Sentinel-2 L2A `B04.tif` COG（`S2A_50SKA_20261206_0_L2A`） | 159,576,011 B（152.19 MiB） | `sentinel-cogs.s3.us-west-2.amazonaws.com`（AWS us-west-2） |
| T2 | `china-latest.osm.pbf` | 1,668,555,043 B（1590.8 MiB，随周更更新） | `download.geofabrik.de`（德国） |
| T3 | GOSAT-2 L1B `.h5`（自有 OpenList + CF Worker 生产链对照） | 410,219,920 B（391.1 MiB） | 自有 OpenList 实例（Google Drive 后端） |

T1 完整直链与校验值见附录 B。

## 3. 主矩阵结果（机器 A，T1 = 152.19 MiB）

| 臂 | 配置 | 探测 | 下载结果 | 吞吐 |
|---|---|---|---|---|
| A0 直连 | `direct` | ✅ size/Range 正常 | 23.092 s | **6.6 MiB/s** |
| B2 免费号无域名 | `cf-proxy` + `*.workers.dev` | ❌ `curl 28` 连接超时 | — | **0（不可用）** |
| B1 免费号+域名·默认解析 | `cf-proxy` + 自定义域 | ✅ | 300 s 仅写入约 1.1 MB 后手动中止 | **<0.1 MiB/s** |
| **B1 免费+域名+优选 IP** | 同上 + `--resolve-ip 141.101.115.1` | ✅ "zero R2 storage; Range pass-through" | **5.347 s**（合并校验 0.399 s，墙钟 6.88 s） | **28.5 MiB/s** |
| D1 cf-r2 | `cf-r2` + 优选 IP | ✅ | 43.787 s（含断点续传接力） | 3.5 MiB/s |
| C1 生产链对照 | `openlist`（T3，391 MiB） | ✅ | **8.905 s** | **43.9 MiB/s** |

- **字节级一致性**：A0 与 B1 下载的 T1 SHA-256 完全相同（`a2007842…f660b`），中转零损坏。
- **B2 补充**：机器 B 上同样不可达（HTTP code 000）。**国内两台不同出口环境的服务器一致复现**。
- **D1 细节**：`cf-r2` 每块为"Worker 拉上游写入 R2（POST）→ 客户端从 R2 回读（GET）"两段串行，虽然外段内段各自不慢，叠加后约为 cf-proxy 的 1/8。R2 分块消费后确认删除（`cleanup_seconds 0.693`），桶内无残留。
- **C1 说明**：对照的是一条**已存在**的 OpenList + CF 自定义域生产链（网盘中转），非本实验新建；它是全场景最快路径，证明"CF 边缘 + 分块并发"路线的天花板很高。

### 3.1 cf-r2 首跑超时与断点续传

D1 首次运行 300 秒超时（128 MiB 主块回读过半）。**重跑同一输出路径后自动续传**：已完成的尾块未重传，仅补拉主块，43.8 秒收尾。断点目录 `.<file>.drill-parts/` + `state.json` 的分块账本机制工作正常。

## 4. CF 边缘 IP 优选 / Edge Selection

两台机器默认 DNS 都解析到同一 IP `172.67.169.163`，且恰好是最差选择。`--resolve-ip` 是免费路线的**必配动作**。

### 4.1 候选筛查（机器 A，`/health`，TLS 握手 / TTFB，秒）

| IP | TLS | TTFB | 10 MB 实测 |
|---|---|---|---|
| **141.101.115.1** | 0.170 | 0.453 | **8.7 MiB/s** |
| **104.18.32.7** | 0.162 | 0.407 | 4.0 MiB/s |
| 172.67.68.1 | 0.343 | 0.535 | — |
| 162.159.135.234 | 0.465 | 0.868 | — |
| 104.17.5.14 | 0.433 | 0.967 | — |
| 172.67.169.163（默认） | 0.520 | **1.245** | <0.1 MiB/s |
| 其余 5 个候选 | — | 不可达 | — |

> 候选 IP 均为 Cloudflare 公共 anycast 段；可达性与质量随地区/时间漂移，此表仅为本轮实测快照，使用时应自行筛查。

### 4.2 优选收益

| 机器 | 默认 TTFB | 优选后 TTFB | 优选后吞吐 |
|---|---|---|---|
| A（国内常规机房） | 1.245 s | 0.453 s | 单流 8.7 MiB/s，4 并发聚合 28.5 MiB/s（**反超直连基线 4.3 倍**） |
| B（广州受限出口） | 2.912 s | 0.233 s | 3.0 MiB/s（直连不可用 → 可用） |

## 5. 引擎参数消融（E1，机器 A，T1，cf-proxy + 优选 IP）

墙钟时间（含合并校验约 0.4–0.8 s）：

| 分块 \ 并发 | 4 | 8 | 16 |
|---|---|---|---|
| 64 MiB | 4.10 s | 3.91 s | — |
| 128 MiB | 6.88 s（默认基线） | **3.74 s（最优）** | **5.92 s（反噬）** |
| 256 MiB | 3.99 s | — | — |

- 最优组合 `128 MiB × 8` ≈ 40.7 MiB/s；**并发 ≥16 反而变慢**（连接建立开销 + 同客户端 IP 的边缘调度竞争）。
- 注：E1 执行期间同机存在一个后台任务（处于零字节冻结态，见 §6），结果视为保守下界。

## 6. 大文件全流程与鲁棒性（T2 = 1590.8 MiB，机器 A）

T2 直连探测即超时（`curl 28`），是"中转救活"的完整样本，也是压力测试：

- **多次中断，零重复传输**：前台超时 kill ×2、凭据模式错误 ×1、进程组被会话关闭连带终止 ×1、静默冻结 ×1 —— 512 MiB（4 个已校验块）跨越全部重启**从未重传**。
- **静默冻结事故（最有价值的发现）**：16:26–19:21 UTC 进程存活但零字节写入、零日志：连接未断但不吐数据，`curl --max-time 300` 未触发，重试路径疑似同步阻塞约 3 小时。**说明客户端需要低速熔断保护**（建议 curl `--speed-limit 64K --speed-time 60` 一类参数 + 进程级 watchdog）。
- **进程组问题**：以 `nohup … &` 启动仍挂在 ssh 会话进程组内，会话收尾的 SIGHUP 会连带杀掉下载；`setsid` 完全脱离后解决。
- **凭据模式**：`--cf-token-stdin` 在 ssh 会话断开后读到空值立即失败；后台运行必须用 `--cf-token-file`（`0600`）。
- **末段成绩**：脱离会话后剩余约 1079 MiB 用时 872.8 s ≈ **1.24 MiB/s 聚合**（4 流 × ~0.31 MiB/s；瓶颈为 geofabrik 源站单流限速，多并发绕不过源站总配额）。
- **完整性**：成品 1,668,555,043 字节，分块合并哈希与整文件重算哈希一致（`00583fa9…bf19`）；geofabrik 不提供官方校验值，`expected_sha256_verified: false` 属预期标注。

## 7. 双机复测（机器 B，T1）

| 项 | 结果 |
|---|---|
| 直连 us-west-2 | ❌ 200 s 超时 |
| `*.workers.dev` | ❌ 不可达（code 000） |
| 自定义域默认 IP | TTFB 2.912 s（慢） |
| **cf-proxy + 优选 IP** | ✅ 50.151 s = **3.0 MiB/s**，SHA-256 与机器 A 下载完全一致（三机字节级交叉验证） |
| OpenList 对照 | 未复测（源端目录临时维护返回 500，非本工具链路问题） |

机器 B 侧还观察到：GitHub 直接克隆 4 分钟仅 124 KB（后改走内网 tar 分发 drill-bit 本体）。**"直连不通 → 中转救活"在受限网络具有普遍性，且中转出口质量受本地最后一公里限制**（同配置下 3.0 vs 28.5 MiB/s）。

## 8. 免费额度与合规 / Quota & Compliance

### 8.1 额度消耗（本轮全程）

| 项 | 消耗 | 免费上限 | 占用 |
|---|---|---|---|
| Workers 请求数 | ≈ 300–400 次（探测 + 13×N 分块 + 重试 + cf-r2 计划/分块操作） | 100,000/天 | <0.5% |
| R2 峰值驻留 | ≤ ~152 MiB（单分块在飞） | 10 GB | ~1.5% |
| R2 Class A/B | 数十次 | 100 万/1000 万 每月 | ≈0 |
| 带宽/出流量 | 数 GiB | Workers 不计带宽、R2 出口免费 | **$0** |

### 8.2 合规确认

- Cloudflare 2023-05 ToS 更新**删除了 §2.8**（免费计划非 HTML 内容占比限制）：允许通过 Cloudflare 提供任何合法内容，剩余约束移至**缓存行为**层面（[ToS 更新公告](https://blog.cloudflare.com/updated-tos)）。
- cf-proxy 是**不缓存的纯流式透传**（Workers `fetch` 默认不缓存响应体），正是大文件场景的推荐形态（免费计划单文件缓存上限仅 512 MB，大文件本就不该进缓存）。
- 免费计划 CPU 10 ms/请求**只计计算时间**，流式字节搬运属 I/O 等待；HTTP Worker **无墙钟时长硬限**，响应体大小无限制（内存 128 MB，必须流式——模板即是）（[Limits](https://developers.cloudflare.com/workers/platform/limits)）。
- 本工具形态是**令牌鉴权的私人中转**，非向第三方提供的开放代理/VPN 服务；数据对象均为公开开放数据（Sentinel-2 COG、OSM），不涉及绕过付费墙或未授权访问。

## 9. 结论速查 / Cheat Sheet

1. **选型**：源站支持 Range → 首选 `cf-proxy`（快 8 倍）；源站不支持 Range 或需异步暂存 → `cf-r2`；已有网盘中转 → `openlist`。
2. **免费路线三件套缺一不可**：Free CF 账号 + **自有域名**（`*.workers.dev` 在大陆/受限网络不可用，两机复现）+ **边缘 IP 优选**（`--resolve-ip`，默认解析可能差 75 倍）。
3. **参数**：`128 MiB × 8` 附近最优；并发 ≥16 反噬。
4. **可靠性**：断点续传经受全部真实故障（kill/超时/冻结/会话终止），已校验块零重传；但存在**静默冻结**风险，等待上游修复（低速熔断）。
5. **成本**：全程 ¥0，额度占用 <1%。

## 附录 A. 复现命令（占位符）

```bash
# 0) 部署中转站：relays/cf-worker/
cp wrangler.jsonc.example wrangler.jsonc   # 改 your-worker.example.com 为你的自定义域
npx wrangler r2 bucket create drill-bit-transit
npx wrangler deploy
npx wrangler secret put TRANSIT_TOKEN      # 从管道输入，勿写文件进 git

# 1) 边缘 IP 筛查（替换为你的域名；选 TTFB 最小者）
for ip in 104.18.32.7 141.101.115.1 172.67.68.1 104.17.5.14; do
  curl -s -o /dev/null -w "$ip %{time_starttransfer}s\n" \
    --resolve your-worker.example.com:443:$ip -m 10 https://your-worker.example.com/health
done

# 2) 探测 → 拉取 → 校验
python3 scripts/drill.py probe --relay cf-proxy \
  --worker-url https://your-worker.example.com --cf-token-file ~/.config/drill-bit/transit.token \
  --resolve-ip <优选IP> --target 'https://…/B04.tif'
python3 scripts/drill.py pull  --relay cf-proxy …（同上参数） --output ./B04.tif
python3 scripts/drill.py verify --file ./B04.tif   # 与源站公布的校验值比对

# 3) 后台长任务（凭据必须 file 模式 + setsid 脱离会话）
setsid nohup python3 scripts/drill.py pull … --cf-token-file … \
  --output ./big.pbf >> pull.log 2>&1 < /dev/null &
```

## 附录 B. 数据对象清单（本轮实测快照）

| 对象 | 直链 | 字节 | SHA-256 |
|---|---|---|---|
| T1 | `https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/50/S/KA/2026/12/S2A_50SKA_20261206_0_L2A/B04.tif` | 159,576,011 | `a2007842ca7d0864c201081f2a5512934d43a243c9664153805fac49828f660b` |
| T2 | `https://download.geofabrik.de/asia/china-latest.osm.pbf` | 1,668,555,043 | `00583fa9dac33aeb871607fb8226cbd05bc404d7db06766aabd0360cead2bf19`（2026-12-16 版本） |

> T2 每周更新，校验值随版本变化；T1 为固定资产可直接引用。

---

## 10. 2026-12-18 双机 Rust v0.1.0 对齐补测与 4.2+ TiB 生产管线实测

为对比原生 Rust 客户端（`drill v0.1.0`，`tokio` + `reqwest/rustls`）并在**无后台干扰的空载条件下**补齐中国广州受限出口机房（机器 B）的全部消融数据，于 2026-12-18 晚高峰（11:31–11:35 UTC，北京时间 19:31–19:35）在机器 A 与机器 B 上使用完全一致的参数对 T1（152.19 MiB）执行对齐补测，所有成功项下载文件的 SHA-256 均与基准 `a2007842ca7d0864c201081f2a5512934d43a243c9664153805fac49828f660b` 逐字节一致。

### 10.1 双机 Rust v0.1.0 对齐实测表（晚高峰空载，T1 = 152.19 MiB）

| 测试臂 | 机器 A（国内常规机房） | 机器 B（广州受限出口机房） | 备注 |
|---|---|---|---|
| `direct`（直连，45s 超时 + 低速熔断） | ❌ 51.7 s 熔断（首块 13.5 MiB/s 后停滞） | ❌ 47.3 s 低速停滞熔断 | 晚高峰跨洋直连在两台机均不稳 |
| `*.workers.dev`（无域名退路） | ❌ 10.0 s 超时不可达 | ❌ 0.35 s 连接失败 | 两轮四测全失败，确认不可作为国内可用链路 |
| `cf-proxy` · 默认 DNS（`172.67.169.163`） | ❌ 10.0 s 探测失败 | ⚠️ `6.25 MiB/s`（`24.336 s`） | 默认解析质量跨机/分时段剧烈波动 |
| `cf-r2` · 优选 IP · 4 并发 | ✅ **`9.47 MiB/s`**（`16.067 s`，R2 即删 `0.45 s`） | ✅ **`4.65 MiB/s`**（`32.741 s`，R2 即删 `0.74 s`） | 较此前 Python 版（3.5 MiB/s）显著提升 |
| `cf-proxy` · 优选 IP · 4 并发 | ✅ **`19.54 MiB/s`**（`7.788 s`，`104.18.32.7`） | ✅ **`7.38 MiB/s`**（`20.624 s`，`141.101.115.1`） | 广州空载较带负载的 3.0 MiB/s 提升 2.4 倍 |
| `cf-proxy` · 优选 IP · 8 并发 | ✅ **`22.93 MiB/s`**（`6.638 s`） | ⚠️ **`6.04 MiB/s`**（`25.199 s`） | T1（152 MiB）按 128 MiB 分块仅 2 块，8 并发无额外切分收益 |
| `cf-proxy` · 非高峰参考（2026-12-16 夜间 Rust 4 并发） | ✅ **`63.84 MiB/s`**（`2.387 s` / `66.84 MB/s`） | — | 说明晚高峰与非高峰骨干带宽存在约 2.8–3× 波动 |

> **选优洞察**：`edge-check` 按 `/health` RTT 排名时，在广州机上选出的最低延迟 IP（`188.114.96.1`）实测吞吐为 `6.58 MiB/s`，而 `141.101.115.1` 跑出 **`7.38 MiB/s`**；低 RTT 不完全等同高持续吞吐，大批量任务建议抽样验证 1–2 个低延迟候选 IP 后固定 `--resolve-ip`。

### 10.2 广州受限机房 4.2+ TiB 长期生产管线对照（`OpenList + CF`）

除单文件消融外，广州机器 B 上还持续运行着一条真实科研数据管线（GOSAT-2 L1B/L2 经 `Colab + rclone -> 网盘 -> OpenList + CF 自定义域名 -> drill-bit 引擎` 回拉），截至 2026-12-18 已连续完成校验并安全落盘 **超过 4.2 TiB（约 1.3 万个 HDF5 文件）**：
- 对日志记录完整的 **253 个大文件切片批次（共 4,763 个文件 / 1.367 TiB）** 统计：
  - **总字节加权均速**：**`8.88 MiB/s`**（`9.31 MB/s`）
  - **批次中位数 / P90**：`9.04 MiB/s` / `9.85 MiB/s`
  - **实测单批峰值**：**`34.87 MiB/s`**
- 结合机器 A 与机器 B 实测可见：`cf-proxy + 自定义域名 + 优选 IP` 适合**零配置/免网盘/免 R2 绑卡**的即时直通拉取；而多 TB 长期冷备份流水线采用 **`colab-rclone + OpenList + CF`** 同样能稳定跑穿受限国际出口。

### 10.3 零 Cloudflare 路线对照：OneDrive 直接作中转站（`Colab + OneDrive + rclone`）

为验证完全不经过 Cloudflare、不使用自定义域名也不搭 OpenList 时“OneDrive 直接充当中转站”的实际吞吐与稳定性，在同一国内常规数据中心（机器 A）上于同日（2026-12-18 18:15 UTC 窗口）对同一基准样本 **T1**（Sentinel-2 L2A `B04.tif`，`159,576,011 B` = `152.19 MiB`）使用 Python 版 `drill-bit v0.2.0` 执行了实盘对照：

- **对照组（直连上游 `direct`）**：在机器 A 上直接用 `curl --max-time 60` 拉取 AWS `us-west-2` 源站，60 秒时仅收到 `153,468,032 B` 即发生操作超时（`curl 28`，未能完赛）；
- **实验组（`--relay colab-rclone`，OneDrive 直拉，零 CF）**：将校验通过的 T1 暂存至 OneDrive 后，分别以 4 并发和 8 并发执行 `drill probe` 与 `drill pull`：

| 并发参数 | `probe` 探测 | 总耗时 (`seconds_this_run`，含 SHA-256) | 端到端有效吞吐 | SHA-256 校验 |
|---|---|---|---|---|
| `--concurrency 4` | ✅ `159,576,011 B` | **`17.706 s`** | **`8.595 MiB/s`**（`9.013 MB/s`） | ✅ `a2007842…f660b` 一致 |
| `--concurrency 8` | ✅ `159,576,011 B` | `19.470 s` | `7.816 MiB/s`（`8.196 MB/s`） | ✅ `a2007842…f660b` 一致 |

- **附加验证**：对 OneDrive 内已存在的 `4.81 GiB`（`5,164,185,600 B`）大型归档对象执行只读 `drill probe --relay colab-rclone`，准确返回字节大小且无异常。
- **选型启示**：
  1. **零域名/零 CF 研究者的最佳起步解**：只要有 OneDrive 与基础 `rclone` 授权，不需要任何域名或 Cloudflare 配置就能把“60 秒直连超时”变成 **`~8.6 MiB/s` 稳定落盘**；
  2. **并发 4 优于 8**：在 `152 MiB` 级文件上，`--concurrency 4` 已吃满 OneDrive 边缘并发，提至 8 反而略增连接建立开销；
  3. **模块化可升级性**：当后续遇到微软 Graph API 限流（碎小文件）或特定校园网/机房直连 OneDrive 抖动时，只需把下半段切换到 `--relay openlist`（复用 CF 优选入口，机器 A 可达 `43.9 MiB/s`），无需在 Colab 端重新搬运源数据。
