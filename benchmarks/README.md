# drill-bit 模块化公开消融实验套件（`benchmarks/`）

本目录提供一套**零第三方 Python 依赖、零硬编码 IP / 域名 / 凭据 / 主机名**的模块化消融实验脚本，覆盖下载内核、Cloudflare 中转、OneDrive / rclone 直拉、Colab 异步转存与跨机（数据中心）对比。所有运行产物默认落盘至已 `.gitignore` 的 `outputs/ablation/`。

## 脚本一览

| 脚本 | 维度 | 是否需联网/凭据 | 核心指标 |
| :--- | :--- | :--- | :--- |
| `common.py` | 公共底座 | 否 | 统一调用 Rust/Python、20ms 磁盘峰值采样、跨平台 mock `rclone`、脱敏 |
| `ablation_engine.py` | 下载内核（E1–E4） | 全离线 | `parts` vs `direct`（1×/2× 磁盘峰值）、跨引擎与旧版 `v0.2` 断点续传、块内 Range 续传流量比、异常响应拦截、批量并发、`302` 重定向、`--edge-race` 纯 JSON stdout、进度回滚 |
| `ablation_colab.py` | Colab 海外转存 | 默认离线 `--mode mock`；可选 `--mode real` | 单文件 `--workers 1/4` vs `--pack-tar` API 调用次数与耗时、`--skip-existing`、`--sync-remote-manifest`、`--continue-on-error` 与 Bearer 凭据防泄露 |
| `ablation_onedrive.py` | OneDrive / `rclone` 直拉 | 支持 `--mock` 或真实远端 | `--concurrency` × `--file-concurrency` 吞吐与 `storage_mode` 对齐；可选对比 OpenList |
| `ablation_cf_relay.py` | 真实网络 / CF 中转 | 联网（未配中转自动 `skip`） | `direct` vs `cf-proxy` vs `cf-r2` vs `openlist` × Rust/Python × 并发 × `--edge-race` |
| `ablation_datacenter.py` | 跨机 / 数据中心调度器 | 本机或任意 SSH 别名 | 批量调度多个节点（支持 `alias=label` 脱敏标签）并自动汇总对比表 |
| `summarize.py` | 结果汇总与脱敏导出 | 否 | 合并目录下全部 JSON 生成 Markdown 表格，支持 `--sanitize --redact <term>` |

## 快速开始

### 1. 一键全离线内核与转存测试（零配置）

```bash
python3 benchmarks/ablation_engine.py --quick --output outputs/ablation/engine.json
python3 benchmarks/ablation_colab.py --output outputs/ablation/colab.json
python3 benchmarks/ablation_onedrive.py --mock --output outputs/ablation/onedrive.json
python3 benchmarks/summarize.py --input-dir outputs/ablation --sanitize
```

#### 可选的大文件偏移测试

`large_offsets.py` 在回环地址按需生成数据，无需下载真实影像。默认由 Python 标准库写入，在 2 GiB 后断流，再由 Rust 接续，直至写完 4 GiB 之后的 12,345 字节。会检查所有数据请求是否连续、无重复，核对整文件摘要和断点回收情况。临时目录需要至少 4.1 GiB 可用空间。快速模式只检验流程，不覆盖 32 位偏移边界。

```bash
mkdir -p outputs
python3 benchmarks/large_offsets.py --quick --writer rust --reader python-curl
python3 benchmarks/large_offsets.py --temp-dir ./outputs --output outputs/large-offsets.json
```

### 2. 使用本地私有 profile 跑真实网络 / CF / OpenList / OneDrive 对比

将 [profile.example.json](profile.example.json) 复制到 `~/.config/drill-bit/bench-profile.json`（**不要提交进公开仓库**），填入你自己的域名、凭据文件路径与远端路径：

```bash
python3 benchmarks/ablation_cf_relay.py \
  --profile ~/.config/drill-bit/bench-profile.json \
  --test-edge-race \
  --output outputs/ablation/cf_relay.json

python3 benchmarks/ablation_onedrive.py \
  --profile ~/.config/drill-bit/bench-profile.json \
  --output outputs/ablation/onedrive_real.json
```

### 3. 跨节点 / 数据中心一键对比（不含任何硬编码主机名）

通过 `--host alias=label` 传入你本机 `~/.ssh/config` 中已有的 SSH 别名，生成公开可分享的脱敏汇总表：

```bash
python3 benchmarks/ablation_datacenter.py \
  --host local=host-local \
  --host my-datacenter=host-dc \
  --remote-repo ~/projects/drill-bit \
  --suites engine,colab,onedrive,cf_relay \
  --sanitize
```

### 4. 在 Colab 或海外节点跑真实 Stage 消融

```bash
python3 benchmarks/ablation_colab.py \
  --mode real \
  --real-remote onedrive:drill-bench-tmp \
  --urls-file urls.txt \
  --workers 2 \
  --cleanup-remote \
  --output outputs/ablation/colab_real.json
```
