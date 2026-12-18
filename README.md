# Paseo 工作台

自托管的编码 Agent 浏览器工作台。

上游 https://github.com/getpaseo/paseo

提交 eed4cb7b0d5343afc1d6ece1a7b78b4a1cf60510

镜像 ghcr.io/getpaseo/paseo@sha256:a2cf4bfc3613555839dba824d095ad8d2268145c61ddd4607e8948383763bb79

发布策略：接入 `lazycat-action` 自动检查上游更新、构建 `.lpk` 并按配置提交商店审核（`.github/workflows/update.yml`）。

本地构建命令为 `lzc-cli project build`。
