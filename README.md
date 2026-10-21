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

# 客户端：注册（一次性注册码，见 config.toml registration_codes）→ 运行
cargo run -p glow-collector -- --register-code CODE --addr http://127.0.0.1:8080/report
cargo run -p glow-collector -- --config client.toml
```

## API（v1）

- `POST /report` — 唯一上报通道（protobuf + HMAC；204/400/401/429/5xx）
- `POST /api/v1/register` — 一次性注册码发放 `host_id/key_id/secret`
- `POST /api/v1/admin/auth` — JWT 登录；`GET /api/v1/admin/hosts`（Bearer）
- `GET /api/v1/status|hosts|history|alerts|incidents|uptime`（alerts 仅返回 firing）
- 管理（Bearer JWT）：`/api/v1/admin/hosts`、`/rules`(CRUD+dry-run)、`/silences`、`/maintenance`
- `GET /api/v1/export?format=csv` — text/csv 分块流式
- `GET /healthz`、`GET /openapi.json`
- `GET /internal/*` — 仅 service token（`x-service-token`），供未来 glow-ai 只读使用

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
  v4（`vnstat_monthly` 月流量）；`PRAGMA user_version` 演进，服务启动时自动迁移。**全新安装**，不兼容、不迁移旧 `stats.db`。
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
NodeDown/NodeUp Incident、outbox 幂等/指数退避/notification_log（**渠道适配器本期未接入**）、
`/api/v1/alerts|incidents` 过滤、uptime 含 MTTR/MTBF 且缺失 bucket 计入不可用）
M4 管理与探测（后端）✅
（hosts CRUD（DB 事实源，TOML 仅种子）、rules/silences/maintenance CRUD、users+argon2/角色/API key、
audit_log、外部探测 tcp/http(s)/dns/ssl（TLS 握手）runner + `/api/v1/probes` 最新结果）
M5 可观测性与前端（核心）✅
（`/healthz`（DB+聚合心跳）、`/metrics`（Prometheus 文本）、export `kind=history|disks|net_quality|custom`、
SQLite 每日 `VACUUM INTO` 备份（保留 N 份）、TLS `http_tls=off|tls|mtls`（tokio-rustls + hyper-util）、
前端：hash 路由（仪表盘/告警/状态页/管理）、搜索/分组过滤、告警面板+事故时间线、主机详情抽屉、
管理页（规则/主机/用户/静默/维护/探测/审计）、暗色模式、`StatusChart` dataZoom）
M5-P2（i18n/PWA/报表）与 M6 glow-ai ◻

## 许可

Apache-2.0（见 LICENSE）。
