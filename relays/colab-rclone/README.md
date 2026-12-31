# Colab + OneDrive + rclone 中转指南（零 Cloudflare / 零域名）

<p>
  <a href="https://colab.research.google.com/github/wst-ki/drill-bit/blob/main/relays/colab-rclone/drill_stage.ipynb"><img src="https://colab.research.google.com/assets/colab-badge.svg" alt="Open In Colab" /></a>
</p>

> 上方 **Open in Colab** 打开主分支的 [drill_stage.ipynb](drill_stage.ipynb)。使用本地源码或尚未发布的版本时，请将同版本的 Notebook 与 `drill_stage.py` 一起上传。第 1 格优先使用已上传的脚本。

第 2 格支持上传 `rclone.conf`、掩码粘贴 OneDrive 授权 JSON 或从 Google Drive 复制配置。Notebook 为本次运行创建临时的私有配置，并通过 `RCLONE_CONFIG` 指定路径，保留原来的默认配置。第 3 格建议上传 `stage_plan.json`。请勿将带签名的 URL 粘贴到会保存或分享的 Notebook 表单中。重启运行环境后需重新提供配置和输入清单。

`drill-bit` 模块化架构的核心原则是：**中转站层的本质，是把跨洋直连拆成“海外近源抓取 + 国内友好回拉”两段——只要某个中转介质对你的本地网络本来就快，就不需要额外再绕一层 Cloudflare。**

如果你手头有 **Microsoft 365 / 高校教育版或个人版 OneDrive**，那么 **OneDrive 本身就已经是一个免费的“自带国内可直连边缘”中转站**：

```text
海外遥感源站 ──(Colab 海外高带宽抓取)──► OneDrive（直接作为中转站）──(本机 drill + rclone 多流直拉)──► 本地落盘 + SHA-256 校验
```

适合场景：
- **零域名、零 Cloudflare、零绑卡、零 VPS / OpenList**，仅靠免费 Google Colab + OneDrive 即可起步；
- 或者需要批量拉取数百 GB 遥感数据、容量需求远超 Cloudflare R2 免费层（10 GB）。

> **同样本实测对照（国内常规数据中心，152.19 MiB Sentinel-2 `B04.tif`）**：在跨洋直连 60 秒超时的同一环境下，经 OneDrive + `--relay colab-rclone`（4 并发）无需 Cloudflare 仅用 **`17.71 s`** 拉回（端到端含本地 SHA-256 校验 **`8.60 MiB/s`**，字节级校验完全一致）。

---

## 方案 A：零 CF / 零域名 — OneDrive 直接作中转站（推荐极简起步）

### 1. `stage` 阶段（在 Google Colab 或海外节点写入 OneDrive）

在本机先生成任务包（**不传 `--openlist-prefix`**）：
```bash
drill stage \
  --list urls.txt \
  --rclone-remote onedrive:remote-sensing-staging \
  --out-dir ./stage-bundle
```
将 `./stage-bundle` 中的 `stage_plan.json` 与 `drill_stage.py` 上传到 Google Colab。JSON 会保留自定义文件名、预期大小和 SHA-256，`urls.txt` 只含地址。请把任务包放在私有目录。默认拒绝覆盖已有任务包，如确需更新生成文件，可用 `drill stage --force`。输入清单仍受保护。

配置好 Colab 中的 `onedrive:` 远端后，在 Notebook 中运行以下命令。
```bash
!curl -fsSL https://rclone.org/install.sh | sudo bash
!python3 drill_stage.py \
  --urls-file stage_plan.json \
  --remote onedrive:remote-sensing-staging \
  --manifest-out staged_manifest.json \
  --workers 2 \
  --skip-existing \
  --sync-remote-manifest \
  --continue-on-error
```
`drill_stage.py` 会支持：
#### 断线后怎么恢复

1. 每个文件上传并确认后，脚本更新本地成功清单并清理临时数据。`--sync-remote-manifest` 在本地缺少清单时先尝试取回远端副本，每次新上传后同步，结束时再同步剩余进度。同步失败时保留本地进度，检查错误后再接续。
2. 断线后用**原计划**加 `--skip-existing --sync-remote-manifest` 重跑。脚本会重新查询远端，仅把本轮确认的条目放进 `items`。仍待复核的旧条目保存在 `pending_items`。如果本轮全部失败，原成功清单保持不变。
3. 转存过程中用 `--continue-on-error` 可保留失败项。将上面命令的输入改为 `--urls-file failed_stage.json`，保持相同远端、OpenList 前缀和清单文件名。脚本按 `run_id` 配对，重新核对成功项并按原顺序合并。重名失败单会另存为 `failed_stage.1.json` 等，请使用最近一次打印的路径。失败单过期或配对失败时，回到第 2 步。
4. `--pack-tar batch_001.tar` 可把小文件打进无压缩归档，减少上传请求。请预留整个归档及当前文件的空间。部分成功的归档无法就地合并。如只补失败项，需另选 `--manifest-out` 和新的归档名，分别保留两份清单。

| 跳过已有文件时的 `verified` | 核对依据 |
|---|---|
| `remote-sha256` | 远端返回的 SHA-256 与预期或旧清单相符 |
| `prior-sha256+remote-size` | 远端没有可用 SHA-256，旧清单记录过摘要，本次复核大小 |
| `remote-size` | 只有预期大小可比对 |

后两种检查都无法发现等长替换。请用可信摘要在拉回后复核。脚本兼容纯文本 URL 和 JSON。源站凭据用 `--bearer-file` 或 `--header-file` 传入，避免把令牌写入参数。

### 2. `pull` 阶段（回到国内本机直接回拉，不走 CF）

- **批量拉取 Colab 产出的清单**：
  ```bash
  drill pull \
    --relay colab-rclone \
    --list staged_manifest.json \
    --require-sha256 --skip-existing \
    --concurrency 4 \
    --out-dir ./downloads
  drill verify --list staged_manifest.json --out-dir ./downloads --require-sha256
  ```
  若 `incomplete_count` 大于零，先补齐转存。确需提前取回可用项时，给 `pull` 加 `--continue-on-error`。`pull` 和 `verify` 都会以非零退出码提示整批未完成。旧清单没有 SHA-256 时，严格模式会拒绝缺摘要的条目。
- **或直接按 OneDrive 路径单文件探测 / 拉取**（无需 `--rclone-remote`）：
  ```bash
  # 1) 探测 OneDrive 远端文件真实字节大小
  drill probe --relay colab-rclone --target 'onedrive:remote-sensing-staging/B04.tif'

  # 2) 多流拉回本地并校验 SHA-256
  drill pull \
    --relay colab-rclone \
    --target 'onedrive:remote-sensing-staging/B04.tif' \
    --concurrency 4 \
    --output ./downloads/B04.tif
  ```

---

## 方案 B：若本地直连受限或源为 Google Drive — 无缝切换下半段为 `openlist` + CF

Google Drive 在国内通常无法直连，或极少数受限出口机房在晚高峰直连 OneDrive 也会波动；**得益于三层模块化设计，你不需要在 Colab 重新搬运数据**，只需在 `stage` 时多传一个 `--openlist-prefix`（或把 `staged_manifest.json` 交给 OpenList 实例）：

```bash
# stage 阶段带上 --openlist-prefix
python3 drill_stage.py \
  --urls-file stage_plan.json \
  --remote gdrive:remote-sensing-staging \
  --openlist-prefix /gdrive/remote-sensing-staging \
  --manifest-out staged_manifest.json

# pull 阶段无缝换插 --relay openlist + 自定义 CF 域名 + --edge-race
drill pull \
  --relay openlist \
  --base-url https://your-openlist.example.com \
  --password-file ~/.config/drill-bit/openlist.pass \
  --edge-race \
  --list staged_manifest.json \
  --out-dir ./downloads
```

---

## 实务边界与避坑建议

1. **微软 Graph API 限流（HTTP 429）**：OneDrive 对百 MB–数 GB 级单个影像（GeoTIFF / HDF5 / 归档包）传输非常友好，但一次并发上传/拉取上千个 KB 级碎文件容易触发 API 限流；建议碎文件先在 Colab 打包为 `.tar` / `.zip` 再入盘，拉取并发默认保持 `--concurrency 4`（实测 4 并发即已跑满单文件边缘，8 并发通常无额外收益）。
2. **Colab 免费时长与磁盘**：免费 Colab 单次会话通常在 12 小时内且空闲易断，磁盘约百 GB；`drill_stage.py` 已内置逐个删除本地临时文件的滚动清盘逻辑，单批建议控制在几十到百余 GB 并及时保存 `staged_manifest.json`。
3. **跨机/校园网波动**：不同地区和运营商访问 OneDrive 边缘的速率会有差异；若本机直连 OneDrive 足够快（如 8–30+ MiB/s），直接使用 **方案 A（零 CF）** 即可；若所在网络直连受限，再切换 **方案 B（OpenList + CF）**。
