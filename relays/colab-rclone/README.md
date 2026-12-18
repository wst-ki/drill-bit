# Colab + OneDrive + rclone 中转指南（零 Cloudflare / 零域名）

<p>
  <a href="https://colab.research.google.com/github/wst-ki/drill-bit/blob/main/relays/colab-rclone/drill_stage.ipynb"><img src="https://colab.research.google.com/assets/colab-badge.svg" alt="Open In Colab" /></a>
</p>

> **一键启动**：直接点击上方 **Open in Colab** 打开 [drill_stage.ipynb](drill_stage.ipynb)，按 5 格表单即可完成 `rclone` 授权（支持上传 `rclone.conf` / 掩码粘贴 token / 从 Google Drive 复制）、断点滚动转存（`--skip-existing --sync-remote-manifest --continue-on-error`）、可选 `.tar` 小文件打包与清单导出，无需手动上传脚本。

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
将 `./stage-bundle` 中的 `urls.txt` 与 `drill_stage.py` 上传到 Google Colab（确保已在 Colab 配置好 `rclone` 的 `onedrive:` 远端），在 Notebook cell 中运行：
```bash
!curl -fsSL https://rclone.org/install.sh | sudo bash
!python3 drill_stage.py \
  --urls-file urls.txt \
  --remote onedrive:remote-sensing-staging \
  --manifest-out staged_manifest.json \
  --workers 2 \
  --skip-existing \
  --sync-remote-manifest \
  --continue-on-error
```
`drill_stage.py` 会支持：
- **滚动清盘 + 逐件同步清单**：每下载完 1 个文件 → 校验 `size` / `sha256` → 上传 OneDrive → 立即删除 Colab 本地临时文件，并将最新 `staged_manifest.json` 实时同步到远端（Colab 断线最多损失当前正在传的那 1 个文件，重跑加 `--skip-existing --sync-remote-manifest` 原地接续）；
- **失败隔离**：加 `--continue-on-error` 后失败条目自动写入 `failed_stage.json`，可直接复跑补齐；
- **小文件防 429**：大量 KB/MB 级碎文件可加 `--pack-tar batch_001.tar` 在临时盘边下边打进单个无压缩 `.tar` 再一次上传，规避微软 Graph API 限流。
- **输入与安全鉴权**：`--urls-file` 同时兼容纯文本 URL 列表与 JSON 清单；需要鉴权的上游源站推荐用 `--bearer-file` / `--header-file`（避免 Token 出现在命令行参数中）。

### 2. `pull` 阶段（回到国内本机直接回拉，不走 CF）

- **批量拉取 Colab 产出的清单**：
  ```bash
  drill pull \
    --relay colab-rclone \
    --list staged_manifest.json \
    --concurrency 4 \
    --out-dir ./downloads
  ```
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
  --urls-file urls.txt \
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
