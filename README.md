# MediaHub

MediaHub 是一个面向 Emby 的媒体库管理与自动化面板：仪表盘、求片/洗版中心、缺失管理（`/gaps`）、
TG 频道监控补缺、115 网盘绑定、以及夸克（quark115）跨盘转存入库。

当前版本：**1.1.5**（2026-12-11），更新内容见 [CHANGELOG.md](CHANGELOG.md)。

## 功能

- 仪表盘 / 媒体库 / 播放统计 / 工单大厅。
- 求片与洗版（`/refine`）：电影 1080p + 4K 双版本、REMUX/特效字幕优先级、剧集整季高画质洗版。
- 缺失管理（`/gaps`）：夸克分享一键解锁并跨盘转存到 115，自动推进 CMS / STRM 与 Emby 刷新。
- TG 频道监控补缺：公开频道巡检、按规则精准入库、频道与状态筛选面板。
- 用户中心 115 绑定、TG 用户机器人 `/bind115`、普通用户可调整已授权媒体库显示/隐藏。
- 完全免费解锁版：不包含 Pro 授权校验。

## 部署

镜像：`ikirito/mediahub:v1.1.5`（同时提供 `latest`）。

```bash
docker pull ikirito/mediahub:v1.1.5
```

最小运行示例（完整示例见 `docker-compose.example.yml`）：

```bash
docker run -d --name mediahub \
  --network host \
  -v /path/to/config:/workspace/config \
  -v /path/to/data:/workspace/data \
  -e APP_VERSION=1.1.5 \
  -e CMS_BASE_URL=http://127.0.0.1:8095 \
  -e CMS_USERNAME=admin \
  -e CMS_PASSWORD=change-me \
  ikirito/mediahub:v1.1.5
```

- 管理端口：`10307`；社区/用户门户端口：`10308`（由应用内部读取 `APP_BIND_HOST` 绑定）。
- 必须持久化 `/workspace/config` 与 `/workspace/data`，否则重启后配置、绑定与任务记录都会丢失。
- `CMS_BASE_URL`、`CMS_USERNAME`、`CMS_PASSWORD` 为必填（也可通过 `CMS_BINDING_CONFIG_PATH` 指向绑定配置）。
- 常用可选变量：`EP_EMBY_LINK_BASE`、`EP_PUBLIC_BASE_URL`、`EP_USER_PORTAL_URL`、
  `EP_115_STRM_BASE_URL`、`EP_HDHIVE_OAUTH_CALLBACK_BASE`、`EP_PLAYBACK_DB_SNAPSHOT`。
  `EP_115_STRM_BASE_URL` 用于生成 STRM 播放地址（例如 `http://192.168.1.100:9527`）。

## 目录结构

```
app/       上游应用主体（含预编译模块）
overlay/   面板、求片/洗版、缺失管理、115 绑定等扩展
templates/ static/ public/   页面与静态资源
config/    运行配置（镜像内为空，运行时挂载）
data/      运行数据（镜像内为空，运行时挂载）
```

## 关于预编译模块与许可证

- 本仓库包含**预编译模块**：`app/core/*.pyc`、`app/main.pyc` 以及部分插件以字节码形式随镜像分发，
  不包含对应的上游源码。
- 上游项目源码与许可证**未随本仓库提供**，本仓库不伪造或替代上游许可证；上游组件版权归其原作者所有。
- 本项目为部署与二次开发镜像，不声称拥有上游代码的版权。使用前请自行确认上游授权条款。

## 安全说明

仓库与镜像均不包含生产数据：无 `.db` / `.sqlite3`、无 Cookie、API Key、Token、密码或私密配置。
`config/`、`data/` 在镜像中为空目录，部署时由挂载提供。若你从旧版本迁移，请自行备份并迁移数据。

## 更新日志

见 [CHANGELOG.md](CHANGELOG.md)。
