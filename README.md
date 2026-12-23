# Paseo

开源 AI 编程智能体工作台 + 内置自托管中继服务器（包名 `peter.lazycat.app.paseo`）。

上游仓库：https://github.com/getpaseo/paseo （版本完全跟随上游 Release，无 `major_offset`）

## 功能架构

- **Paseo 工作台（`/`）**：官方 `ghcr.io/getpaseo/paseo` Web UI 与 Daemon，需懒猫微服登录鉴权访问。
- **自托管中继服务（`/relay` & `/ws`）**：基于上游 `packages/relay/src/route-auth.ts` 与 `cloudflare-adapter.ts` 协议内置的 WebSocket 中继网关，支持 `v1`、`v2` 与 `rt-` preimage 鉴权。
  - 微服内置 Daemon 首次启动时自动写入 `~/.paseo/config.json` 启用本机中继（`127.0.0.1:6768`，对外公布 `<AppDomain>:443` + `publicUseTls: true`），后续可在 Paseo 设置中自由调整。
  - 外部电脑的 `@getpaseo/cli` 也可通过 `/relay` 页面复制地址与新版 `daemon.relay` CLI 配置命令接入本机中继。
- **安全边界**：公开路径仅限 `/ws`、`/health`、`/relay`、`/relay/api/status`；网关仅对携带 `serverId` + `role` 参数的 `/ws` 放行至中继服务，其余 `/ws` 请求（Daemon 直连通道）强制校验 `X-HC-User-ID` 或本机回环来源。
- **数据持久化**：`/lzcapp/var/home:/home/paseo`、`/lzcapp/var/workspace:/workspace`。

发布策略：接入 `lazycat-action` 自动跟踪上游 semver tag、构建镜像并提交商店审核（`.github/workflows/update.yml`）。

本地构建命令：`lzc-cli project build`。
