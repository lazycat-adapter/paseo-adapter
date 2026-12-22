# Paseo Relay

懒猫微服专用 Paseo WebSocket 中继服务器（包名 `cloud.lazycat.app.paseo-relay`）。

上游仓库：https://github.com/getpaseo/paseo （基于 `packages/relay` 源码构建中继服务）

## 升级兼容性

保留与商店 `v1.0.0` 完全一致的运行时架构：
- `subdomain: paseo-relay`、`public_path: ["/"]`
- `/` 静态状态与 Endpoint 复制页面（`content/index.html`）
- `/ws`、`/health` 反向代理至 `http://relay:8080`
- PostgreSQL 16 挂载 `/lzcapp/var/pgdata:/var/lib/postgresql/data`，`POSTGRES_USER=relay`、`POSTGRES_DB=relay`、`POSTGRES_PASSWORD={{ stable_secret "root_password" }}`
- 中继服务使用 Bun + PostgreSQL `pending_frames` 持久化缓冲，并直接引入上游 `packages/relay/src/route-auth.ts` 支持 `rt-` preimage 鉴权

发布策略：接入 `lazycat-action` 自动跟踪上游 semver tag（`major_offset: 1`），构建镜像并提交商店审核（`.github/workflows/update.yml`）。

本地构建命令：`lzc-cli project build`。
