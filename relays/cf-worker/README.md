# Cloudflare Worker 中转站部署指南（`cf-proxy` / `cf-r2`）

本目录提供一套可一键部署的 Cloudflare Worker 中转站模板，同时支持：
- **`cf-proxy`（默认，无需 R2，免绑卡）**：仅用 Cloudflare Workers 做 HTTP Range 流式透传，无需开通 R2、不占用存储额度，实测吞吐显著高于 R2 两段式（配合自定义域名与 `--edge-race` 为速度首选）。
- **`cf-r2`（可选开启 R2 分块缓冲）**：128 MiB 分块写入 R2 后由客户端回拉并立即 `DELETE`（客户端默认滑动窗口峰值 `≤ 5 GiB`）。

---

## 1. 准备条件

1. 一个 **Cloudflare 免费账号**（Workers Free 计划包含每日 10 万次请求）。
2. 一个 **已托管到 Cloudflare DNS 的自定义域名**：
   - 受限于国内多地网络连通性，`*.workers.dev` 与 `*.r2.dev` 实测常超时不可达，因此自定义域名在多数场景下是必要条件。
   - 域名只需位于公共后缀列表（PSL）内并支持修改 NS（Name Servers）托管至 Cloudflare；本项目不推荐任何具体域名服务商或后缀，可自行在 Bilibili 搜索关键词 **`cloudflare托管`**、**`免费域名`** 了解可用方式。
3. **如仅使用 `cf-proxy`**：无需绑定银行卡或开通 R2。
4. **如需启用 `cf-r2`**：在 Cloudflare 控制台开通 R2 通常需绑定国际信用卡以完成验证（信用卡注册/申请本身通常免费，R2 免费层每月含 10 GB 存储、100 万次 Class A / 1000 万次 Class B 操作且免出口流量费）；是否需要开通取决于个人条件，本项目不做任何办卡或购买建议。

---

## 2. 方式 1：零 Node.js 部署（推荐新手 — 一键按钮 / 网页复制粘贴）

无需在本机安装 Node.js 或 `wrangler`，直接在浏览器完成免 R2 的 `cf-proxy` 部署：

### 方式 1A：Deploy to Cloudflare 一键部署

<p>
  <a href="https://deploy.workers.cloudflare.com/?url=https://github.com/wst-ki/drill-bit/tree/main/relays/cf-worker/quick-deploy"><img src="https://deploy.workers.cloudflare.com/button" alt="Deploy to Cloudflare" /></a>
</p>

点击按钮后按引导授权 Cloudflare 账号，完成部署后在 Worker 的 **Settings → Variables and Secrets** 中新增 Secret `TRANSIT_TOKEN`（高强度随机字符串），并在 **Settings → Domains & Routes → Add → Custom Domain** 绑定你在 Cloudflare 托管域名下的子域名（如 `drill.example.com`）。

### 方式 1B：网页复制粘贴 `worker.bundle.js`（4 步搞定）

1. 打开仓库中的单文件纯 JS 构建产物 [worker.bundle.js](worker.bundle.js) 并点击复制全文。
2. 登录 Cloudflare Dashboard → **Workers & Pages → Create → Create Worker**（ES Module 格式）→ **Deploy** → **Edit code**，全选替换为刚复制的 `worker.bundle.js` 并点击 **Deploy**。
3. 进入 **Settings → Variables and Secrets**：
   - 新增 **Secret**：`TRANSIT_TOKEN` = 高强度随机字符串（本机可运行 `openssl rand -base64 32` 生成，不要提交到 Git）；
   - 新增 **Text**：`ALLOWED_HOSTS` = `*`（或填允许的上游域名白名单，如 `*.amazonaws.com,*.earthdata.nasa.gov`）。
4. 进入 **Settings → Domains & Routes → Add → Custom Domain**，绑定你自己的子域名（如 `drill.example.com`）。

---

## 3. 方式 2：本地 Wrangler CLI 部署（默认 `cf-proxy` 免 R2 模式）

> 确保本机已安装 Node.js（≥ 18）并通过 `npx wrangler login` 登录你的 Cloudflare 账号。

```bash
cd relays/cf-worker
cp wrangler.jsonc.example wrangler.jsonc
```

编辑 `wrangler.jsonc`，将 `your-worker.example.com` 改为你自己在 Cloudflare 托管域名下的子域名（例如 `drill.example.com`）。

> 注意：`wrangler.jsonc` 已被加入 `.gitignore`，请勿提交包含个人真实域名的配置到公开仓库。

接着部署 Worker 并注入高强度随机访问令牌（不要将令牌写入文件）：

```bash
npx wrangler deploy
npx wrangler secret put TRANSIT_TOKEN
```

部署完成后验证健康检查接口（配合本机 `drill` 测速）：

```bash
curl -sS https://your-worker.example.com/health
# 预期返回: {"ok": true, "service": "drill-bit-cf-worker", "r2_enabled": false, "probe_endpoint": "/probe"}
```

> **关于 `/probe` 微测速端点**：本模板自 `0.2.0` 起新增了需 Bearer 鉴权的 `GET /probe?bytes=1048576`（流式返回 `64 KiB`–`4 MiB` 测试字节，不回源、不触碰 R2），供客户端 `edge-check` 与 `--edge-race` 进行真实下行微测速；未升级的旧版 Worker 返回 `404` 时，客户端会自动优雅降级为 RTT 延迟排序，保持完全向后兼容。

---

## 4. 可选：启用 `cf-r2` 分块缓冲

如果你的源站适合分块落 R2 缓冲，可在 Cloudflare 开通 R2 后执行：

1. 创建桶并绑定：
   ```bash
   npx wrangler r2 bucket create drill-bit-transit
   ```
2. 打开 `wrangler.jsonc` 中被注释的 `"r2_buckets"` 配置块。
3. 重新部署：
   ```bash
   npx wrangler deploy
   ```
4. **强烈建议在 Cloudflare 控制台 → R2 → `drill-bit-transit` → Settings → Object lifecycle rules 中添加一条 1 天（1 day）自动过期清理规则**，防止客户端异常断网时孤立分片长期占用 10 GB 免费存储。

---

## 5. 安全与合规配置说明

- **Token 校验**：除 `/health` 外的全部接口均要求 `Authorization: Bearer <TRANSIT_TOKEN>`，采用 SHA-256 摘要 + 常量时间比较（`timingSafeEqual`）。
- **源站白名单（`ALLOWED_HOSTS`）**：默认为 `"*"`（仅允许公开 HTTPS 源站，始终拦截内网/回环/CGNAT/云元数据 IP 与 URL 内嵌账密）。正式长期部署建议改为所需科研数据域名列表，例如：
  ```jsonc
  "ALLOWED_HOSTS": "*.amazonaws.com,*.earthdata.nasa.gov,scihub.copernicus.eu"
  ```
- **合法使用边界**：本模板仅作为个人鉴权的科研数据中转通道，禁止用作开放代理或 VPN，使用时请遵守数据源平台与 Cloudflare 服务条款。
