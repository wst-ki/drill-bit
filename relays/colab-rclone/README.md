# Colab + rclone + 网盘中转指南

适合场景：
- 没有绑定外币卡（无法开通 Cloudflare R2），或手头没有可用自定义域名；
- 或者需要批量拉取数百 GB 遥感数据、希望先在海外免费节点中转到 OneDrive / Google Drive 再慢慢回拉。

## 两阶段接力流程

1. **`stage` 阶段（在 Colab 或轻量海外节点运行）**
   用本机 `drill stage` 生成任务脚本与 `urls.txt`，或直接在 Colab 中安装 `rclone` 并运行 `drill_stage.py`：
   ```bash
   !curl -fsSL https://rclone.org/install.sh | sudo bash
   # 配置好 rclone remote（例如 onedrive:）后：
   !python3 drill_stage.py \
     --urls-file urls.txt \
     --remote onedrive:remote-sensing-staging \
     --openlist-prefix /onedrive/remote-sensing-staging \
     --manifest-out staged_manifest.json
   ```
   脚本会依次把海外遥感数据拉入你的网盘，计算 `size` 与 `sha256`，并生成标准 `staged_manifest.json`。

2. **`pull` 阶段（回到国内本机或服务器执行）**
   拿到 `staged_manifest.json` 后，直接交由 `drill-bit` 统一下载引擎经 OpenList + 自定义 CF 域名（或本地 `rclone`）分块断点回拉并校验 SHA-256：
   ```bash
   python3 scripts/drill.py pull \
     --relay openlist \
     --base-url https://your-openlist.example.com \
     --password-file ~/.config/drill-bit/openlist.pass \
     --list staged_manifest.json \
     --out-dir ./downloads
   ```
