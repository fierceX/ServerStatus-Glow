# ServerStatus-Glow

轻量服务器监控（重构版，依据 `docs/REFACTOR_DESIGN.md` v7）。

- 服务端：Rust + axum 0.8 + SQLite(WAL)，单进程；`crates/server`（HTTP/API）+ `crates/server-core`（领域/存储/聚合，无 HTTP 依赖）。
- 客户端：`crates/collector`，HTTP `application/x-protobuf` + HMAC-SHA256 上报（严格序号防重放）。
- 前端：`web/`（Vue3 SPA，单一事实源，类型与 `/openapi.json` 同步）。
- 协议：`crates/protocol`（proto + HMAC；无 gRPC、无 JSON 通道）。

## 快速开始

```bash
# 服务端（开发模式）
cp config.toml config.local.toml
# 设置 master_key（secrets.toml 或环境变量 SSR_MASTER_KEY）
cargo run -p glow-server -- --config config.local.toml --dev-insecure

# 校验配置
cargo run -p glow-server -- --config config.local.toml --config-test

# 客户端：注册（一次性注册码；config.toml 默认空，显式配置 registration_codes 或 SSR_REGISTER_CODE）→ 运行
cargo run -p glow-collector -- --register-code CODE --addr http://127.0.0.1:8080/report
cargo run -p glow-collector -- --config client.toml
```

## API（v1）

- `POST /report` — 唯一上报通道（protobuf + HMAC；204/400/401/429/5xx）
- `POST /api/v1/register` — 一次性注册码发放 `host_id/key_id/secret`
- `POST /api/v1/admin/auth` — JWT 登录（按 IP 失败限速：5 次/300s）；`GET /api/v1/admin/hosts`（Bearer）
- `GET /api/v1/status|hosts|history|alerts|incidents|uptime`（alerts 仅返回 firing）
- 管理（Bearer JWT）：`/api/v1/admin/hosts`、`/rules`(CRUD+dry-run)、`/silences`、`/maintenance`
  - 写操作与 `/users`、`/audit`、`/probes` 仅 `admin` 角色；`viewer` 按用户 `group_scope`（逗号分隔 group_id）过滤可见主机、规则、静默/维护窗口与 dry-run 结果；空 `group_scope` 的 viewer 默认不可见任何主机。
- `GET /api/v1/export?format=csv` — text/csv 分块流式
- `GET /openapi.json`；`GET /healthz`（DB 可读+可写、聚合 5 周期/清理 25h 心跳）；`GET /metrics`（Prometheus 文本：
  ingest/告警/outbox/probe 计数、写队列深度/容量、写延迟直方图、429 计数、outbox 积压、聚合滞后/清理心跳、DB 大小）
- 通知渠道配置（`config.toml`，重启生效；`GET /api/v1/admin/channels` 只读列出 name/kind）：

```toml
[alerts.channels.log]
type = "log"

[alerts.channels.webhook]
type = "webhook"
url = "https://example.com/glow-hook"
secret = ""          # 可选；设置后携带 X-Glow-Signature: sha256=<hmac_hex>
timeout_ms = 5000
```

  规则 `channels` 指定通知渠道名（空则不产生 outbox 通知）；冷却期内状态正常评估但不重复通知。
  外部探测结果（`probe_ok` / `probe_latency_ms` / `probe_cert_days`）可直接用于告警规则，
  SSL 探测额外输出证书到期剩余天数。
- `GET /internal/*` — 仅 service token（`x-service-token`），供未来 glow-ai 只读使用

## 安全与部署

- **默认监听与 TLS**：示例配置 `http_tls = "off"`，仅适合本地/内网或置于 TLS 反向代理之后。
  公网部署请启用 `http_tls = "tls"|"mtls"`，或在反代层终止 TLS，并限制 `/api/v1/admin/*`、
  `/api/v1/register`、`/report` 的访问来源。
- **公开只读端点**：`/api/v1/status|hosts|history|alerts|incidents|uptime|probes|maintenance`
  与 SPA 静态资源设计为公开只读（不要求登录），用于状态页；不要将管理接口与公开状态页混在同一无鉴权边界内，
  也不需要登录即可读取的部署请自行通过反代/IP 白名单限制。
- **注册码**：`config.toml` 默认 `registration_codes = []`（不预置可用口令）；需要注册时显式填写一次性码，
  注册成功后即落库消费。
- **反向代理转发头**：仅当直连 peer 命中 `trusted_proxies`（IP 或 CIDR）时才采信 `X-Forwarded-For`，
  按从右向左跳过受信代理取第一个非受信地址；未配置时完全忽略转发头。TLS 与明文路径都注入对端地址，
  登录失败限速按此真实 IP 计数。
- **凭证比较**：配置管理员口令与 `internal_token` 使用恒定时间比较；DB 用户口令使用 Argon2。
- **Docker Compose**：挂载 `./data:/data`（保留 `stats.db` 及 `-wal/-shm`），而非单挂 `stats.db` 文件；
  首次启动前确保宿主 `./data` 对容器用户 `10001` 可写（如 `mkdir -p data && sudo chown 10001:10001 data`）。

## vnStat 月流量（可选）

默认关闭。开启后客户端把 **vnStat 的当月累计**随上报发送（协议字段 `vnstat_month_in/out/month/iface/collected_at`），
服务端写入 `vnstat_monthly(host_id, month, iface)`，作为**“月流量”的唯一事实源**；不会与 `network_in/out`
（网卡自开机累计）或 `agg_stats.net_in_delta`（服务端按区间派生的字节差）混算。

```toml
# client.toml
vnstat = true
vnstat_iface = ""      # 空 = 同月所有接口求和；也可指定 "eth0" / "eth0,eth1"
vnstat_cmd = ""        # 空 = PATH → 平台默认路径
vnstat_cache_secs = 60 # vnStat 自身分钟级更新，避免每 tick fork
```

或 CLI：`--vnstat --vnstat-iface eth0 --vnstat-cmd /opt/homebrew/bin/vnstat`。

平台差异（实现只调用 vnStat CLI，优先 `vnstat --json m`，失败回退 `LC_ALL=C vnstat -m` 文本解析）：

| 平台 | 安装 / 服务 | 可执行文件 | 数据库与权限 |
|---|---|---|---|
| Linux | `apt install vnstat && systemctl enable --now vnstat` | `/usr/bin/vnstat` | `/var/lib/vnstat/vnstat.db`；采集器需 root 或 `usermod -aG vnstat <user>` |
| FreeBSD | `pkg install vnstat && sysrc vnstat_enable=YES && service vnstat start` | `/usr/local/bin/vnstat` | `/var/db/vnstat/vnstat.db`；通常需 root |
| macOS | `brew install vnstat && brew services start vnstat` | `/opt/homebrew/bin/vnstat`（Apple Silicon）/`/usr/local/bin/vnstat`（Intel） | Homebrew 前缀下 `var/lib/vnstat/vnstat.db`；无需 root |

验证：`vnstat --json m | head` 能输出 JSON；页面卡片显示“月流量”（**不带月份标签**，计量周期由主机 vnstat 配置/`MonthRotate` 决定，不一定是自然月；同时保留“累计流量（自开机）”），
`GET /api/v1/status` 的 `servers[].vnstat` 可见；未安装/权限不足时只打一次 warn，不影响常规上报。

## 网络质量探测（可选）

默认关闭：采集器不会创建探测线程，也不会向 `cu/ct/cm` 三个目标发起任何连接。
需要时通过配置或 CLI 显式开启：

```toml
# client.toml
net_quality = true
```

或 `--net-quality`。开启后后台线程周期性 TCP 握手三个目标
（`cu/ct/cm.tz.cloudcpp.com:80`），结果随上报写入 `net_quality`，`/api/v1/status` 的
`servers[].net_quality` 可见；关闭时上报的 `net_quality` 为空，前端不显示该段。

## 部署发布（Linux / FreeBSD）

按目标平台与组件交叉构建并生成可直接安装的部署包（服务端/客户端分开打包）：

```bash
./scripts/deploy-release.sh --platform linux --component server
./scripts/deploy-release.sh --platform freebsd --component collector
./scripts/deploy-release.sh --platform all --component all
# 可选参数：--arch x86_64|aarch64、--out DIR、--skip-build、--skip-web
```

- `--platform`：`linux`、`freebsd` 或 `all`（默认 `all`）；`--component`：`server`、`collector`（别名 `client`）或 `all`（默认 `all`）。
- 产物在 `dist/deploy/`：`glow-server-<platform>-<arch>-<version>.tar.gz`、`glow-collector-<platform>-<arch>-<version>.tar.gz`、`sha256sums.txt`。
- 服务端包：`glow-server`、`web/` 静态资源、`config.toml`、Linux systemd 单元或 FreeBSD `rc.d/glow_server`、`install.sh`。
- 客户端包：`glow-collector`、`client.toml.example`、Linux systemd 单元或 FreeBSD `rc.d/glow_collector`、`install.sh`。
- 安装：解压后 `cd glow-server`（或 `glow-collector`），执行 `sudo ./install.sh`；加 `--enable` 同时 enable 并启动服务。
  默认路径：二进制 `/usr/local/bin/`、配置与数据 `/opt/ServerStatus/`、服务端静态资源 `/usr/share/glow/web/`；安装不会覆盖已有的 `config.toml` / `.env` / `client.toml`。
- 构建依赖：`zig`、`cargo-zigbuild`、`rustup target add <triple>`（服务端还需 `pnpm`；可用 `--skip-web` 复用已有 `web/dist`）。

## 构建与测试

```bash
make fmt-check && make clippy && make test   # rust 门禁
make web-build                              # pnpm install + build
make smoke                                  # 端到端冒烟
make openapi                                # 生成 openapi.json + web/src/api/generated.d.ts
make cross                                  # 交叉构建 Linux musl + FreeBSD（zig/cargo-zigbuild）
```

- 交叉构建依赖：`rustup target add x86_64-unknown-linux-musl x86_64-unknown-freebsd`、
  `brew install zig`、`cargo install cargo-zigbuild`；产物在 `target/<triple>/release/`。
- Linux musl 为**静态** ELF；FreeBSD 产物为 `FreeBSD 14` ELF，仅依赖 `libc.so.7/libm.so.5/libthr.so.3`
  （采集器 FreeBSD 实现走 `sysctl/getifaddrs/getfsstat`，不链接 `libkvm/libgeom/libdevstat` 等系统库）。
- **vnStat 单位换算**：JSON 输出优先，且按版本处理单位——`jsonversion=1`（vnStat 1.x）的 `rx/tx` 是 **KiB**，
  解析时 ×1024；`jsonversion=2`（vnStat 2.x）已是 **bytes**。月份取 `date{year,month}`（`id` 只是序号），
  接口名 v1=`id`、v2=`name`；无 JSON 时回退 `LC_ALL=C vnstat -m` 文本（KiB/MiB/GiB→bytes）。
  服务端/API/前端统一以 **bytes** 存储与格式化。
- **ZFS 统计口径**：FreeBSD（以及 Linux 上检测到 ZFS 时）用 `zpool list -Hp -o name,size,allocated,free,health`
  显示**存储池**（mount=池名，fs=zfs），并跳过 `getfsstat/sysinfo` 返回的 **数据集** 挂载点
  （否则会显示 `/pool/dataset1` 等一堆条目且容量含义混淆）。`zpool` 不可用时只告警一次并跳过数据集，不展示错误数据。
- **OS 图标**：`web/public/image/os/*.svg`（取自 `../ServerStatus-Theme-Glow/public/image/os`），
  前端按 `labels.os` → 否则 `sys_info.os_name` 映射到文件名；仅使用图标资源，不做 emoji 替代。

- MSRV：1.94（CI：stable 1.96 + 1.94 双 job）
- 数据库：初始 Schema v1（`schema/schema.sql`）+ 迁移 v2（注册码落库）/v3（`alert_transitions` 自增修复）/
  v4（`vnstat_monthly` 月流量）/v5（`probe_alert_state` 探测告警状态）；`PRAGMA user_version` 演进，服务启动时自动迁移。**全新安装**，不兼容、不迁移旧 `stats.db`。
- OpenAPI 契约：`utoipa` DTO 为唯一 REST 契约源，`glow-server --openapi` 导出 `openapi.json`，
  `openapi-typescript` 生成前端类型；CI 做 drift diff。
- CI：`cargo fmt/clippy/test`（1.96 + 1.94 MSRV）、schema 初始化 + `foreign_key_check` + v2 迁移断言、
  OpenAPI diff、`smoke.sh` + `e2e.sh`、web lint/typecheck/build。
- 容量测试方案：`docs/CAPACITY.md`（发布前执行，非 M0/M1 门槛）。

## 里程碑

M0 契约（proto/HMAC/Schema v1）✅ M1 server-core（双队列 writer/只读池/级联聚合/QueryService/ingest）✅
M2 collector + 注册 + status/history API + 最小 SPA ✅
（M2 收口：`/alerts`·`/incidents` 参数绑定修复、`--dev-insecure` 显式开发口令、注册码 v2 落库 + 限速、
清理任务分批 + 聚合心跳、`read_pool_size`/`static_spa`/`max_lookback_secs` 接线、OpenAPI 契约闭环、
旧前端配置/旧 systemd 名/调试产物拆迁）
M3 告警引擎/Incident/可用性/维护窗口/静默 ✅
（规则 CRUD + dry-run、`inactive→pending→firing→recovered` 持久化状态机、冷却/flapping/silence/maintenance、
NodeDown/NodeUp Incident、outbox 幂等/指数退避/notification_log；内置 `log` 与 `webhook` 渠道（可选 HMAC）、
外部探测告警（probe_ok/probe_latency_ms/probe_cert_days）与 SSL 证书到期解析；
`/api/v1/alerts|incidents` 过滤、uptime 按 bucket 对齐/排除未完成 bucket/MTTR 仅已关闭事故）
M4 管理与探测（后端）✅
（hosts CRUD（DB 事实源，TOML 仅种子）、rules/silences/maintenance/users+argon2/角色/API key、
`group_scope` 按 host 分组过滤、audit_log、外部探测 tcp/http(s)/dns/ssl runner + `/api/v1/probes` 最新结果、
探测/登录/注册限速与恒定时间口令比较、TLS/反代真实 IP 注入）
M5 可观测性与前端（核心）✅
（`/healthz`（DB 可读+可写+聚合/清理心跳）、`/metrics`（计数/队列/写延迟直方图/429/outbox 积压/聚合滞后）、
`/api/v1/admin/channels` 渠道只读列表、export `kind=history|disks|net_quality|custom`（仅 csv）、
SQLite 每日 `VACUUM INTO` 备份（保留 N 份）、TLS `http_tls=off|tls|mtls`（tokio-rustls + hyper-util）、
前端：hash 路由（仪表盘/告警/状态页/报表/管理）、搜索/分组过滤、告警面板+事故详情抽屉、主机详情抽屉、
管理页（规则编辑/启停/渠道勾选、主机/探测编辑、用户/静默/维护/审计）、暗色模式、`StatusChart` dataZoom）
M5-P2（i18n/PWA）与 M6 glow-ai ◻（报表页已提供可用性/历史点/CSV 导出）

## 许可

Apache-2.0（见 LICENSE）。
