# ServerStatus-Glow 重构设计文档

> 版本：v7（草稿）
> 更新：v7 按第四轮审核修复——容量测试移出 M0 验收（SQLite 定为 v1 主存储）、级联聚合等待上游提交、客户端严格序号约束、ByteStream 类型与 CSV 内容类型，并落实全部非阻断建议（seq CHECK、user_version、连接 PRAGMA、清理索引、recovered 事件语义等）。
> 范围：服务端（Rust）、客户端（Rust）、前端（Vue3）、可选 AI 助手（Mink 集成）、构建/发布
> 前提：**不要求历史兼容**——新旧系统不共存。新库直接初始化（初始 Schema v1），不提供旧 `stats.db` 导入工具；旧 API/URL/参数/协议一律删除，不做重定向；Python client、jinja、rhai、maturin、gRPC 直接移除，不以 feature 或 debug 通道形式保留。
> 关联仓库：
> - `ServerStatus-Glow`：Rust server/client + 嵌入前端（本仓库）
> - `ServerStatus-Theme-Glow`（`../ServerStatus-Theme-Glow`）：Vue3 主题源码，src 已入库
> - `mink`（`../mink`）：可嵌入 AI agent runtime，可选集成

---

## 1. 背景与问题

### 1.1 现状盘点（已核实的证据）

**服务端**
- 单个 `Arc<Mutex<Connection>>` 串行访问 SQLite（`server/src/db.rs`），聚合与 `VACUUM` 长事务会阻塞写库。
- 历史 API `get_stats_by_timerange`（`server/src/db.rs` L487-580）：
  - `ORDER BY timestamp ASC LIMIT 1000`：1s 上报时，1h/8h/12h 只返回区间开头约 16 分钟；
  - 原始/聚合两个分支都硬编码 `disks: vec![]`：磁盘历史从未真正返回；
  - 聚合网络量用 `MAX()`，语义为「累计值」，与「周期流量」易混淆。
- 并发模型混乱：`sync_channel + std::Mutex` 在 `tokio::spawn` 中阻塞 `send`（`server/src/stats.rs`），DB 队列满即丢数据。
- 配置：`config::from_str` 对 TOML `unwrap()`；默认 `admin/admin`；`jwt_secret` 空则每次启动随机。
- 部署：`docker-compose.yml` 仍挂载 `stats.json`，数据库无持久卷；CI `rust.yml` 只监听 `dev` 分支。
- 测试：几乎为零；`Database::new("stats.db")` 用 CWD 真实文件，无法安全单测。

**客户端**
- `print_sysinfo()` 是空壳（`client/src/sys_info.rs` L425-431），`--sys-info` 无输出。
- `--proxy/--no-proxy` 参数未实现；URL 解析 `split('/')[2]` 可能 panic；DNS 只取第一个地址。
- Linux/FreeBSD 的 TCP、线程统计口径不一致（线程数实为进程数）。

**前端（ServerStatus-Theme-Glow）**
- 源码已入库（`src/` 完整），但 `package.json` 名称仍为 `server-status-theme-light`，版本 1.3.0。
- 手写 `ServerData` 类型已与服务端漂移（缺 `load` 字段，`serverHistory?: any`）。
- 无 API 层：请求全部写在 `App.vue` 里；`fetchWithTimeout`、`MAX_RETRY_COUNT`、`requestInProgress`、`retryCount` 等为死代码。
- 历史数据依赖 `/json/history.json` 且无类型；`findServerHistory` 仅按 `name` 匹配。
- `StatusChart` 无 `dataZoom`，长区间不可读；无 loading/error/空态组件；样式偏硬编码。
- 无测试、无前端 CI；`dist/` 与服务器 `web/` 拷贝不同步（服务器 `web/assets/index-8ec935e4.js` vs 主题 `dist/assets/index-46be2c30.js`）。

**可选技术判断**
- DuckDB：**不引入**。写入高频小事务、需交叉编译 Android/armv7/FreeBSD、数据量只需 SQLite 索引即可；未来若要离线分析，用「SQLite→Parquet 导出→DuckDB 只读分析」的两层结构。
- Mink：**可集成，但作为独立 sidecar**（`glow-ai`），只读工具白名单；不嵌入 `stat_server` 主进程，避免 MSRV/二进制/安全边界问题。

---

## 2. 目标与原则

### 2.1 目标
1. 单一事实源：`common` 协议 + `QueryService` 查询接口 + OpenAPI 类型。
2. 数据层可测、可迁移、可聚合；写入不因查询/聚合阻塞。
3. 前端类型与服务端强一致，API 层独立，图表可扩展。
4. 可选 AI 助手（Mink）作为独立组件接入，不污染核心。
5. 一套 CI/CD 覆盖 server/client/web/glow-ai 的可构建性与测试。

### 2.2 非目标
- 不做微服务拆分；保持单进程服务端 + 可选 sidecar。
- 不保留旧 `/json/*`、jinja detail/map、Python client、rhai webhook。
- 不为「未来可能的大规模」引入 MQ、分布式存储、K8s 编排。

### 2.3 原则
- **协议先行**：proto/OpenAPI 是两端唯一契约；前端类型由契约生成。
- **读写分离**：所有写由单一 DB writer 串行提交，查询使用只读连接池；消除单连接 Mutex 串行。
- **领域纯净**：领域层不依赖 axum/rusqlite；`anyhow` 只出现在二进制入口。
- **默认安全**：主机上报 HMAC token；AI 组件只读；默认禁止弱口令。
- **可回滚**：新 schema 自身版本化迁移（v1→v2+）；**不导入旧数据、不做旧协议兼容**。

### 2.4 精简原则（去复杂化摘要）

- **一个进程**：服务端单进程 + 可选 glow-ai sidecar；不做第二套服务端实现。
- **一份协议**：上报统一 HTTP `application/x-protobuf`（生产与调试同一协议），删除 JSON 通道与 gRPC。
- **一套模板**：通知只用 minijinja + 内置渠道预设；删除 rhai 脚本引擎。
- **一条渲染路径**：页面全部由 SPA 渲染；删除服务端 jinja detail/map 与 prettytable，不做旧 URL 重定向。
- **新库即新版本**：初始 Schema v1 直接初始化，不迁旧数据；版本号只描述新系统自身演进。
- **一种发布路径**：原生二进制/deb/rpm + Docker；删除 Python/maturin/PyPI、heroku、drone、upx、gRPC 产物。
- **详细清单见第 17 节**；验收标准见 17.4。

---

## 3. 功能规划（重构后 v1 能力集）

> 本节定义「轻量监控」完整能力集：不引入外部 MQ/DB/微服务，全部在单服务端或可选 sidecar 内实现。

### 3.1 能力总览

| 类别 | 现状 | 重构后新增 | 优先级 |
|---|---|---|---|
| 告警 | 模板内手写阈值 | 规则化告警引擎、冷却/去重/静默/恢复 | P0 |
| 事故 | 无 | Incident、可用性/在线率、维护窗口、状态页 | P0 |
| 主机管理 | 改 TOML+重启 | DB 持久化、管理 API/UI、热加载 | P0 |
| 探测 | 仅在线/掉线 | TCP/HTTP/SSL 证书/DNS 黑盒探测 | P1 |
| 指标 | 基础 CPU/内存/磁盘/网络 | 每网卡、磁盘 IO、温度、可选容器，插件化 | P2 |
| 权限 | 单 admin | 只读 token、API key、组级权限、审计 | P1 |
| 数据出口 | 无 | CSV 导出、日/周报表、Parquet 归档、备份 | P1 |
| 自监控 | 无 | /healthz、/metrics、结构化日志 | P1 |
| 通知 | 模板发送 | 失败重试、发送记录、webhook 签名 | P2 |
| 前端 | 卡片/网格/列表 | 过滤搜索、告警面板、主机详情、管理页、暗色、i18n、PWA | P1 |

### 3.2 规则化告警引擎（核心缺口）

- **声明式规则**：`metric operator threshold for duration`，例如 `memory_usage >= 85% for 5m`、`disk_usage >= 90% for 10m`、`online == false for 30s`、`ping_loss >= 20%`。
- **指标集**：cpu / memory / swap / disk / network_speed / ping_latency / ping_loss / online / 外部探测结果。
- **级别与覆盖**：`info / warning / critical`；全局默认规则 + 按 host（或 host 标签）覆盖阈值。
- **状态机**：`inactive → pending（条件已满足，condition_since 起算）→ firing（达到 duration）`；**recovered 只是转换事件**（写入 `alert_transitions`），通知发出后状态回到 `inactive`，不是长期稳定态。
- **持久化可恢复**：`phase / condition_since / last_transition_at / last_notified_at / cooldown_until / flapping_count` 落 `alert_state`，进程重启后可恢复“已持续 4 分钟”的 pending 状态并继续 duration 计时。
- **冷却与 flapping**：按 host+rule 冷却（`cooldown_until`）；滑动窗口内转换次数（`alert_transitions` 计数）超阈值判定 flapping 并抑制重复通知。
- **静默**：按 host/标签/规则/时间窗屏蔽。
- **可调试**：规则 dry-run / 预览某时间窗是否触发；保留现有 `--notify-test` 并升级为 UI 测试按钮。
- **架构影响**：新增 `AlertRule` 领域对象与 `alert_state` 表；独立规则引擎任务（扫描内存快照与探测结果）；产生 `AlertTriggered` / `AlertRecovered` 核心事件。

### 3.3 事故、可用性与维护窗口

- **Incident**：每次掉线/告警创建记录，含 start/end、持续时间、关联主机、规则、级别；前端时间线展示。
- **可用性**：日/月/年在线率 `uptime %`、MTTR/MTBF 简易统计（从 incidents + raw online_ratio 计算）。
- **维护窗口**：`maintenance_windows(host|group, start, end)`；窗口内不触发告警、状态页标记「维护中」。
- **状态页**：公开只读 `/status`（独立 SPA 路由或嵌入式页面），展示在线状态 + 最近事故 + 维护状态。

### 3.4 主机元数据管理与热加载

- 主机元数据（name/alias/labels/location/group/notify/weight）**持久化到 DB**，TOML 仅作为启动种子。
- `POST/PATCH/DELETE /api/v1/admin/hosts` + 前端管理页；动态注册（hosts_group）落库，GC 只清 stats 不清元数据。
- 非敏感配置热加载（labels、规则、通知渠道、阈值）；敏感项（secret、绑定地址、TLS）重启生效。
- 架构：`ConfigStore`（静态层 + DB 层）+ 变更事件订阅。

### 3.5 外部主动探测（黑盒监控）

- `ProbeSpec`：`tcp://host:port`、`http(s)://url`（状态码/响应时间/关键字）、`ssl://host:port`（剩余天数）、`dns://name`。
- 探测 job 独立调度（每 30s/60s），结果入 `probe_results` 表并进入同一告警管线。
- 复用现有 cu/ct/cm 网络质量探测：抽成通用 `Probe` 接口。

### 3.6 细粒度指标与插件化采集

- 每网卡吞吐（按名/类型展示）、每磁盘 IO（读写速率、iops，Linux `/proc/diskstats`）、温度/风扇（hwmon/NVMe/`sensors`/FreeBSD `sysctl`）、电池（笔记本/ARM）。
- 可选 Docker 容器 CPU/内存（不碰 K8s）。
- **插件化**：`Collector` trait 允许用户在配置中声明自定义指标采集器（如 shell 脚本输出键值），不必 fork 客户端。

### 3.7 访问控制与审计

- 只读查看 token / API key；面板支持「公开只读」或「登录可见」。
- 多管理员（用户表 + 密码哈希 / Argon2）或至少多 API key；组级查看 token（如「仅看某机房」）。
- 审计日志：配置变更、告警静默、主机删除、导出操作。

### 3.8 导出与归档

- `GET /api/v1/export?format=csv`（历史、磁盘、网络质量）。
- 日/周聚合报表（基于 1d 聚合，随通知或定时生成）。
- `export-parquet` 工具：SQLite → Parquet/DuckDB（离线分析，不进入主链路）。
- 数据库备份：`sqlite3 backup` API 定时快照，保留 N 份。

### 3.9 可观测性与通知可靠性

- `GET /healthz`（DB 可写、聚合心跳）；`GET /metrics`（prometheus 文本：上报数/丢弃数/DB 写延迟/告警数）。
- `tracing` 结构化日志 + 日志轮转；面板显示服务端运行时长、DB 大小、最后聚合时间。
- 通知可靠性：单渠道失败重试 + 指数退避、`notification_log` 发送记录、webhook HMAC 签名、告警升级（warning→critical，可选）。

### 3.10 前端能力

- 搜索 / 标签过滤 / 分组筛选 / 排序（group/location/os/labels）。
- 告警面板（当前 firing + 历史 incidents）、主机详情页、管理员配置页（主机/规则/静默/探测/通知测试）。
- 暗色模式、中英文、PWA 安装与离线状态页、公开状态页模式（无设置入口）。

### 3.11 明确不做（守住轻量）

- 日志采集/ELK、APM、trace
- 自建 Prometheus 兼容 TSDB / 完整 PromQL
- Agent 远程命令执行通道
- K8s operator / 多云大规模编排
- 多租户 SaaS、复杂 RBAC
- 自定义仪表盘编辑器（Grafana 的事）
- 分布式/联邦监控（多 master 同步）
- 原生移动 App（PWA 足够）

### 3.12 v1 优先级

| 优先级 | 功能 |
|---|---|
| P0 | 规则告警引擎、Incident/可用性/维护窗口、主机元数据 API + 热加载、公开状态页 |
| P1 | 外部探测（TCP/HTTP/SSL/DNS）、只读 token/API key + 审计、CSV 导出 + 报表、/healthz + /metrics、前端过滤/告警/详情/暗色/i18n |
| P2 | 插件化采集（温度/磁盘 IO/容器）、通知重试/签名/发送记录、PWA |

---

## 4. 目标架构

```text
┌────────────────────────────────────────────────────────────────┐
│ web/  (Vue3 SPA，源码入库，类型由 OpenAPI 生成)                │
└───────────────▲────────────────────────────────────────────────┘
                │ REST /api/v1/*（SSE 用于 AI 流式）
┌───────────────┴────────────────────────────────────────────────┐
│ server (bin)                                                   │
│  ├─ api/          axum 路由、鉴权、DTO、OpenAPI                 │
│  ├─ ingest/       HTTP /report（application/x-protobuf）         │
│  ├─ state/        内存快照、在线判定、排序                       │
│  ├─ alert/        规则引擎 + incident + silence                 │
│  ├─ notify/       outbox 消费 + channel adapters                 │
│  └─ app/          装配、信号、graceful shutdown                 │
├────────────────────────────────────────────────────────────────┤
│ server-core (lib，无 HTTP 依赖)                                 │
│  ├─ domain/       Sample / HostSnapshot / Alert / Incident       │
│  ├─ config/       TypedConfig + 校验 + 环境变量覆盖              │
│  └─ service/      QueryService（内部） + 私有 HTTP API 协议       │
├────────────────────────────────────────────────────────────────┤
│ storage (内部模块)                                              │
│  ├─ schema/       schema.sql（初始 v1）+ 后续版本化迁移          │
│  ├─ writer/       双优先级队列 + dispatcher → 短事务 writer          │
│  ├─ repo/         只读 StatsRepository + SqliteRepo + MemRepo    │
│  └─ aggregator/   1m→5m→30m→1h→1d 级联聚合 job（写任务投递）     │
└────────────────────────────────────────────────────────────────┘
        ▲                    ▲                        ▲
        │                    │                        │
   collector (bin)       glow-ai (bin, 可选)      (future) exporter
   采集 trait + 平台实现   Mink runtime + 只读工具    SQLite→Parquet→DuckDB
   HTTP protobuf 上报      GET 内部读 API / POST summarize（独立端口/服务凭证）
```

### 4.1 仓库/目录建议

```text
ServerStatus-Glow/
├── Cargo.toml                    # workspace
├── crates/
│   ├── protocol/                 # proto + 生成代码 + DTO（含 TS 生成脚本）
│   ├── collector/                # 客户端库 + bin
│   ├── server-core/              # 核心库（无 HTTP）
│   ├── server/                   # bin：axum 装配（protobuf 解码用 prost）
│   └── glow-ai/                  # bin（可选 feature）：Mink 只读诊断
├── web/                          # 前端源码（从 Theme-Glow 迁入，单一事实源）
│   ├── src/
│   ├── package.json
│   └── dist/                     # 构建产物（或 build.rs 生成，gitignore）
├── schema/                       # 初始 schema.sql（v1）+ 新系统后续迁移
├── tools/
│   └── export-parquet/           # (可选) 离线分析导出；无旧库迁移工具
├── docs/
└── .github/workflows/
```

---

## 5. 数据层设计

### 5.1 存储选型：SQLite（WAL）为事实源

| 决策点 | 选择 | 理由 |
|---|---|---|
| 主存储 | SQLite + WAL | 高频小写入、单文件、备份简单；写入模型实测通过后保留 |
| 写入并发 | **双优先级队列 + dispatcher**（high: ingest/alert/credential；low: aggregation/cleanup）→ 单一串行短事务 writer | 高优先于低优；聚合不阻塞上报 |
| 读并发 | **只读连接池**（N 个只读连接） | API 查询与写互不阻塞 |
| 初始化 | `schema/schema.sql`（初始 v1）直接建库；后续 `PRAGMA user_version` 版本化演进 | 不迁旧 schema，版本号只描述新系统 |
| 索引 | `(host_id, ts)` 复合索引 + 清理索引 + outbox/幂等键索引 | 范围扫描毫秒级 |
| 保留策略 | raw 保留期与上报周期默认建议 5-10s 上报、raw 7d、agg 365d；正式发布前按容量测试确认后调整 | 后台 job 分批删除 |
| 容量测试 | 方案与 TBD 指标写入 `docs/CAPACITY.md`；**不阻断 M0/M1**，在正式发布或出现实际性能问题时执行 | SQLite 为**已确定的 v1 主存储** |
| 离线分析 | 可选：`export-parquet` → DuckDB | 本次不引入 DuckDB 依赖 |

> DuckDB 结论：不作为主存储。容量事实：**100 台主机 × 1 秒上报 ≈ 31.5 亿行/年**（100×86 400×365），百万行/年 的早期判断错误，因此推荐默认上报周期 5-10 秒、raw 保留先按建议值配置。**SQLite + WAL 为已确定的 v1 主存储**；`docs/CAPACITY.md` 只记录测试方案与 TBD 指标，不设 M0/M1 门槛，在正式发布或出现实际性能问题时执行；当前不引入**写入分片**等实现分支。未来跨年分析仍走 Parquet/DuckDB 离线层。

### 5.2 初始 Schema v1（可执行草案）

```sql
CREATE TABLE hosts (
  id         INTEGER PRIMARY KEY,
  name       TEXT NOT NULL UNIQUE,
  alias      TEXT NOT NULL DEFAULT '',
  group_id   TEXT NOT NULL DEFAULT '',
  meta_json  TEXT NOT NULL DEFAULT '{}',      -- labels/location/type/weight/notify
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE host_credentials (
  id               INTEGER PRIMARY KEY,   -- 独立凭证 ID：一个主机可同时有旧/新 key（轮换窗口）
  host_id          INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  key_id           TEXT NOT NULL,         -- 签名头携带；轮换时新增一条，旧 key 保留至 expires_at
  secret_ciphertext BLOB,                 -- 方案A：secrets 文件 master key 加密的密钥（AES-GCM）
  -- 方案B（不存实际密钥）：secret_ciphertext 置空，运行期由 master_key + host_id/key_id 确定性派生
  seq_last         INTEGER NOT NULL DEFAULT 0,  -- 防重放：**该凭证**已接受的最大 sample_seq
  created_at       INTEGER NOT NULL,
  expires_at       INTEGER,               -- 轮换窗口内新旧 key 同时有效
  revoked_at       INTEGER,
  UNIQUE(host_id, key_id)
);

CREATE TABLE stats_raw (
  host_id        INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts             INTEGER NOT NULL,             -- UTC 秒
  seq            INTEGER NOT NULL CHECK(seq > 0),  -- 客户端单调序号（防重放/去重），必须 >0
  cpu            REAL,
  load_1         REAL,
  load_5         REAL,
  load_15        REAL,
  memory_total   INTEGER, memory_used INTEGER,
  swap_total     INTEGER, swap_used INTEGER,
  network_in     INTEGER, network_out INTEGER,
  network_rx     INTEGER, network_tx INTEGER,  -- 瞬时速度 B/s
  online4        INTEGER, online6 INTEGER,
  tcp_estab      INTEGER, udp INTEGER, process INTEGER, thread INTEGER,
  PRIMARY KEY (host_id, ts)
) WITHOUT ROWID;

CREATE TABLE disk_snapshots (
  host_id    INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts         INTEGER NOT NULL,
  mount      TEXT NOT NULL,
  fs         TEXT NOT NULL,
  total      INTEGER, used INTEGER, free INTEGER,
  PRIMARY KEY (host_id, ts, mount)
) WITHOUT ROWID;

CREATE TABLE net_quality (
  host_id   INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts        INTEGER NOT NULL,
  carrier   TEXT NOT NULL,      -- 'cu' | 'ct' | 'cm'
  latency_ms REAL, loss_rate REAL,
  PRIMARY KEY (host_id, ts, carrier)
) WITHOUT ROWID;

CREATE TABLE agg_stats (
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts INTEGER NOT NULL,
  granularity INTEGER NOT NULL, -- 60/300/1800/3600/86400
  cpu_avg REAL, cpu_max REAL,
  mem_avg INTEGER, mem_max INTEGER,
  net_in_avg REAL, net_in_max REAL, net_out_avg REAL, net_out_max REAL,
  net_in_delta REAL, net_out_delta REAL,   -- 周期流量差值（聚合新增）
  online_ratio REAL,
  PRIMARY KEY (host_id, bucket_ts, granularity)
) WITHOUT ROWID;

CREATE TABLE alerts (
  id INTEGER PRIMARY KEY,
  host_id INTEGER REFERENCES hosts(id) ON DELETE SET NULL, kind TEXT NOT NULL,   -- NodeUp/NodeDown/Custom
  ts INTEGER NOT NULL,
  detail_json TEXT NOT NULL DEFAULT '{}',
  ai_summary TEXT                        -- 可选：glow-ai 生成
);

CREATE TABLE alert_rules (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  metric TEXT NOT NULL,               -- cpu/memory/swap/disk/network_speed/ping_loss/online/probe/custom:*
  op TEXT NOT NULL,                   -- > >= < <= ==
  threshold REAL NOT NULL,
  duration_secs INTEGER NOT NULL DEFAULT 0,
  severity TEXT NOT NULL DEFAULT 'warning',  -- info/warning/critical
  enabled INTEGER NOT NULL DEFAULT 1,
  host_scope TEXT NOT NULL DEFAULT '*',      -- '*' 或 host name / 标签表达式
  notify_channels TEXT NOT NULL DEFAULT '{}',
  updated_at INTEGER NOT NULL
);

CREATE TABLE silences (
  id INTEGER PRIMARY KEY,
  scope TEXT NOT NULL,                -- host:<name> | rule:<id> | label:<k=v> | all
  starts_at INTEGER NOT NULL,
  ends_at INTEGER NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  created_by TEXT NOT NULL DEFAULT ''
);

CREATE TABLE alert_state (
  rule_id INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  phase          TEXT NOT NULL DEFAULT 'inactive',  -- inactive/pending/firing（持续稳定态）
  condition_since INTEGER,               -- 条件满足起始；重启后可恢复“已持续 4 分钟”
  fired_at       INTEGER,
  last_transition_at INTEGER,
  last_notified_at INTEGER,              -- 冷却/去重依据
  cooldown_until  INTEGER,
  flapping_count INTEGER NOT NULL DEFAULT 0,  -- 滑动窗口内转换次数
  last_value REAL, last_eval_ts INTEGER,
  PRIMARY KEY (rule_id, host_id)
) WITHOUT ROWID;

CREATE TABLE alert_transitions (
  id INTEGER PRIMARY KEY,
  rule_id INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts INTEGER NOT NULL,
  from_phase TEXT NOT NULL,
  to_phase TEXT NOT NULL,                 -- 例: firing → inactive（恢复时）
  event TEXT NOT NULL DEFAULT '',         -- 'fired'/'recovered'/'pending'，语义明确
  reason TEXT NOT NULL DEFAULT ''
) WITHOUT ROWID;

CREATE TABLE incidents (
  id INTEGER PRIMARY KEY,
  host_id INTEGER REFERENCES hosts(id) ON DELETE SET NULL,
  host_name      TEXT NOT NULL DEFAULT '',     -- 审计快照：删除主机后仍可读
  host_meta_json TEXT NOT NULL DEFAULT '{}',   -- alias/labels/location 快照
  kind TEXT NOT NULL,                 -- NodeDown/Alert/Maintenance
  severity TEXT NOT NULL DEFAULT 'warning',
  started_at INTEGER NOT NULL,
  ended_at INTEGER,
  rule_id INTEGER REFERENCES alert_rules(id) ON DELETE SET NULL,
  detail_json TEXT NOT NULL DEFAULT '{}',
  ai_summary TEXT
);

CREATE TABLE maintenance_windows (
  id INTEGER PRIMARY KEY,
  scope TEXT NOT NULL,                -- host:<name> | group:<gid> | all
  starts_at INTEGER NOT NULL,
  ends_at INTEGER NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  created_by TEXT NOT NULL DEFAULT ''
);

CREATE TABLE probes (
  id           TEXT PRIMARY KEY,       -- 稳定标识，如 tcp-h1-ssh
  kind         TEXT NOT NULL,          -- tcp/http/ssl/dns/custom
  target       TEXT NOT NULL,          -- host:port / url / domain
  interval_secs INTEGER NOT NULL DEFAULT 60,
  timeout_ms   INTEGER NOT NULL DEFAULT 5000,
  enabled      INTEGER NOT NULL DEFAULT 1,
  labels       TEXT NOT NULL DEFAULT '',
  rule_binding TEXT NOT NULL DEFAULT '',  -- 关联告警规则表达式
  updated_at   INTEGER NOT NULL
);

CREATE TABLE probe_results (
  id INTEGER PRIMARY KEY,
  probe_id TEXT NOT NULL REFERENCES probes(id) ON DELETE CASCADE,
  ts INTEGER NOT NULL,
  ok INTEGER NOT NULL,
  latency_ms REAL,
  status_code INTEGER,
  detail_json TEXT NOT NULL DEFAULT '{}',
  UNIQUE(probe_id, ts)
);

CREATE TABLE notification_outbox (
  id           INTEGER PRIMARY KEY,
  idempotency  TEXT NOT NULL,          -- 如 alert:<rule>:<host>:<fired_at>
  channel      TEXT NOT NULL,
  event        TEXT NOT NULL,         -- NodeUp/NodeDown/AlertTriggered/AlertRecovered
  payload_json TEXT NOT NULL DEFAULT '{}',
  status       TEXT NOT NULL DEFAULT 'pending',  -- pending/ok/failed
  attempts     INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  created_at   INTEGER NOT NULL,
  completed_at INTEGER,
  UNIQUE(idempotency, channel)        -- 同一事件多渠道各自成行，不冲突
);

CREATE TABLE agg_disk_stats (
  host_id     INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts   INTEGER NOT NULL,
  granularity INTEGER NOT NULL,
  mount       TEXT NOT NULL,
  total_avg   INTEGER, used_avg INTEGER,
  PRIMARY KEY (host_id, bucket_ts, granularity, mount)
) WITHOUT ROWID;

CREATE TABLE agg_net_quality (
  host_id     INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts   INTEGER NOT NULL,
  granularity INTEGER NOT NULL,
  carrier     TEXT NOT NULL,
  latency_avg REAL, latency_max REAL, loss_avg REAL,
  PRIMARY KEY (host_id, bucket_ts, granularity, carrier)
) WITHOUT ROWID;

CREATE TABLE custom_metrics_raw (
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts      INTEGER NOT NULL,
  key     TEXT NOT NULL,
  value   REAL,
  PRIMARY KEY (host_id, ts, key)
) WITHOUT ROWID;

CREATE TABLE agg_custom_metrics (
  host_id     INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts   INTEGER NOT NULL,
  granularity INTEGER NOT NULL,
  key         TEXT NOT NULL,
  avg_value   REAL, max_value REAL,
  PRIMARY KEY (host_id, bucket_ts, granularity, key)
) WITHOUT ROWID;

CREATE TABLE notification_log (
  id INTEGER PRIMARY KEY,
  channel TEXT NOT NULL,
  event TEXT NOT NULL,
  host_id INTEGER,
  ts INTEGER NOT NULL,
  success INTEGER NOT NULL,
  error TEXT
);

CREATE TABLE users (
  id INTEGER PRIMARY KEY,
  username TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  role TEXT NOT NULL DEFAULT 'admin', -- admin/viewer
  api_key_hash TEXT,
  group_scope TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL
);

CREATE TABLE audit_log (
  id INTEGER PRIMARY KEY,
  actor TEXT NOT NULL,
  action TEXT NOT NULL,
  target TEXT NOT NULL DEFAULT '',
  detail_json TEXT NOT NULL DEFAULT '{}',
  ts INTEGER NOT NULL
);

-- 查询/清理/消费索引（Schema 承诺，必须存在）
CREATE UNIQUE INDEX uq_stats_raw_host_seq ON stats_raw(host_id, seq);
CREATE INDEX idx_stats_raw_ts ON stats_raw(ts);
CREATE INDEX idx_disk_snapshots_host_ts ON disk_snapshots(host_id, ts);
CREATE INDEX idx_disk_snapshots_ts ON disk_snapshots(ts);
CREATE INDEX idx_net_quality_host_ts ON net_quality(host_id, ts);
CREATE INDEX idx_probe_results_ts ON probe_results(ts);
CREATE INDEX idx_agg_stats_bucket ON agg_stats(bucket_ts, granularity);
CREATE INDEX idx_agg_disk_bucket ON agg_disk_stats(bucket_ts, granularity);
CREATE INDEX idx_agg_net_bucket ON agg_net_quality(bucket_ts, granularity);
CREATE INDEX idx_custom_raw_host_ts ON custom_metrics_raw(host_id, ts);
CREATE INDEX idx_custom_raw_ts ON custom_metrics_raw(ts);
CREATE INDEX idx_custom_agg_bucket ON agg_custom_metrics(bucket_ts, granularity);
CREATE INDEX idx_outbox_consume ON notification_outbox(status, next_attempt_at);
CREATE INDEX idx_incidents_host_time ON incidents(host_id, started_at);
CREATE INDEX idx_alerts_host_time ON alerts(host_id, ts);
CREATE INDEX idx_alert_transitions_time ON alert_transitions(host_id, ts);
CREATE INDEX idx_notification_log_time ON notification_log(ts);
CREATE INDEX idx_audit_log_time ON audit_log(ts);

PRAGMA user_version = 1;  -- 初始 schema 版本；后续演进用 user_version 迁移

-- 级联策略：stats_raw/disk_snapshots/net_quality/agg_*/custom_metrics 随 hosts 删除级联；
-- alerts/incidents 保留审计（host_id SET NULL + incidents 保留 host_name/host_meta_json 快照）；
-- outbox 独立于业务表，按 (idempotency, channel) 消费；至少一次投递语义，允许极端情况下重复。
```

关键约束：
- 所有时间为 UTC 秒。
- `network_*` 语义文档化：`network_in/out` 为累计计数，`network_rx/tx` 为速率；聚合层提供 `delta`（周期差值）与 `avg_speed` 两种口径。
- 每个 SQLite 连接初始化执行：`PRAGMA foreign_keys=ON;`、`PRAGMA busy_timeout=5000;`、WAL；schema 加载后 `PRAGMA user_version=1`，后续演进以 user_version 迁移。
- 上报幂等：`stats_raw` 以 `(host_id, ts)` 为业务键执行 `INSERT ... ON CONFLICT(host_id, ts) DO UPDATE`；`(host_id, seq)` 唯一索引用于服务端防重放去重。

### 5.3 聚合设计（写入模型）

```text
high queue (ingest / alert / credential) ──┐
low queue  (aggregation / cleanup) ────────┼─→ dispatcher（biased select: high → low)
                                          │        │
API query ──→ 只读连接池（N 个只读连接） ◄──┼────────┘
                                            │
                                    单一 DB writer（仅短事务）─→ SQLite WAL
```

- 写任务分为**两条优先级队列**（Tokio mpsc 是 FIFO，单队列无法保证高优先于低优）：
  - high：ingest / alert_state / host_credentials；
  - low：aggregation / cleanup。
  - dispatcher 使用 `tokio::select! { biased; high → …; low → … }`，high 空时才消费 low。
- **DB writer 只执行短事务**（单 host 或单 bucket 级别），禁止在 writer 内做大范围扫描。
- 聚合流程：独立任务先用**读连接**计算已关闭 bucket（不含写），再把**有限大小的 upsert 批次**（如 ≤1000 行/批）投递到 low queue；清理同理按时间片分批。
- **确认语义**：ingest/alert 任务带 `oneshot`，writer 提交后回 `Ok`，失败回 `Err`；/report 以此决定 204/5xx；仅“可丢”任务（不要求确认）允许多播/broadcast。
- 级联：raw → 1m → 5m → 30m → 1h → 1d；幂等 `INSERT ... ON CONFLICT DO UPDATE`；断点续跑与回填。
- 长期磁盘/网络质量/自定义指标使用 `agg_disk_stats / agg_net_quality / agg_custom_metrics`，网络在 `agg_stats` 记录 `net_in_delta/net_out_delta`。
- 调度：独立 tokio 任务按粒度错峰；**每批 low 任务携带 oneshot，上一层提交成功后才推进后继 bucket/粒度**（1m 未落库不计算 5m）；缺失 bucket 通过查询**已提交**的聚合表识别（不引入 aggregation_progress 表）。

---

## 6. 领域模型

拆分当前 `HostStat`（`server/src/payload.rs`）为四层：

| 类型 | 职责 | 依赖 |
|---|---|---|
| `StatSample` | 上报报文解码结果，校验字段 | protocol |
| `HostSnapshot` | 内存状态：在线、最后上报、排序 meta | domain |
| `StatsRow` / `AggRow` | 持久化行 | storage |
| `HistoryWindow` / dto | API 输出 | api |

新增类型：
```rust
struct HistoryQuery {
    host: Option<String>,
    start: i64,
    end: i64,
    granularity: Granularity, // Raw|Minute|FiveMin|HalfHour|Hour|Day
    disks: bool,
    cursor: Option<String>,
    limit: u32, // 默认 500，上限 2000
}
```

错误：领域与 service 使用 `thiserror`；`anyhow` 仅限 bin。

---

## 7. 服务端设计

### 7.1 上报入口

- HTTP `POST /report`：唯一生产与调试通道，Content-Type 固定 `application/x-protobuf`；无 JSON 分支、无 gRPC。
- **持久化语义**：`ingest` 解码+校验后，写任务携带 `oneshot` 投递 **high queue**；`/report` 等待**事务提交成功**后返回 `204 No Content`；提交失败返回 `5xx`；入队失败/队列满返回 `429`（响应 `Retry-After`）。
- **幂等**：`(host_id, ts)` 执行 `INSERT ... ON CONFLICT DO UPDATE`；`(host_id, sample_seq)` 唯一索引做服务端去重（seq ≤ `seq_last` 直接返回已确认）。
- **HMAC 鉴权（M0 定义、M2 交付）**：
  - `host_credentials`：独立凭证 ID + `UNIQUE(host_id, key_id)`；**一个主机在轮换窗口可同时持有多把 key**。密钥存储二选一：
    1. `secret_ciphertext`：secrets 文件中的 master key（AES-GCM）加密后入库；
    2. 不存实际密钥：运行期由 master key + host_id/key_id **确定性派生**（HKDF），DB 中 `secret_ciphertext` 为空。
    `secret_hash` 不能用于 HMAC 校验（哈希不可逆），已废弃。
  - 签名串必须规范化编码（禁止裸拼接字段）：`POST\n/report\n{host_id}\n{key_id}\n{ts}\n{sample_seq}\n{sha256(body)}`，UTF-8、固定字段顺序，`HMAC-SHA256`。
  - 时间窗：`X-Timestamp` 允许 ±300s；序号策略：**默认仅接受 `seq == seq_last + 1`**（严格递增，乱序/跳跃返回 400 要求重传，旧 seq 按已确认处理）；若需容忍跳跃，改为显式开启滑动窗口（如 1024 窗口）并单独成档。
  - `seq_last` 推进与 `stats_raw` 插入必须**同一事务**提交，避免 seq 已确认但数据未入库。
  - 轮换：新增 `key_id` 凭证并存至 `expires_at`；吊销置 `revoked_at`；客户端按新 `key_id` 签名，旧 key 到期前仍可验证。
- **注册/预置流程（P2 最小端到端一部分）**：管理员预置（导入 `key_id + secret`）或限速的 `POST /api/v1/register`（一次性注册码）发放凭证；不依赖 P4 管理页。

- 内部事件（`tokio::sync::broadcast`）：可丢事件 `HostUp / HostDown / HostSample / ProbeResult`。
- **可靠事件**：`AlertTriggered / AlertRecovered / IncidentCreated / OutboxTask` 不依赖 broadcast；在**同一写事务**中写入 `notification_outbox`（`(idempotency, channel)` 唯一），由 outbox worker 消费、重试（`attempts`/`next_attempt_at`）、更新最终状态；语义为 **at-least-once**（外部发送成功但崩溃在写 ok 之前时可能重复）。
- 规则引擎任务：每 30s 扫 `StateStore` 与 `probe_results`，评估 `alert_rules`，写 `alert_state` + `incidents` + `notification_outbox`（同一事务）；支持 dry-run 与 silences。
- `notify` pipeline：outbox worker 按严重度路由 → minijinja 渲染 → 发送（tg/email/webhook/log）；失败退避重试，最终状态写回 outbox 并留 `notification_log`。
- `AlertTriggered / AlertRecovered` 经 API/outbox 投递 `glow-ai`（若启用），摘要回写 `incidents.ai_summary`。

### 7.3 配置

- 单一 `TypedConfig`：严格校验（重复 name、空 secret、默认口令告警、`start<=end` 无关）。
- 分层：`config.toml` → `SSR_*` 环境变量 → secrets 文件。
- `--config-test` 覆盖全部规则，输出校验报告。
- `admin_pass`/`jwt_secret` 为空时 fail-fast（生产）；开发模式可显式 `--dev-insecure`。

### 7.4 API（v1，无旧路由）

```
GET  /api/v1/status                        # 公开只读快照
GET  /api/v1/hosts                         # 主机元信息（含过滤/labels）
GET  /api/v1/history                       # 见 HistoryQuery
GET  /api/v1/alerts                        # 当前 firing 告警
GET  /api/v1/incidents                     # 事故列表/时间线
GET  /api/v1/uptime?host=&range=           # 日/月/年在线率
GET  /api/v1/export?format=csv             # text/csv 分块流式响应（非 SSE）
GET  /status                               # 公开状态页（SPA 路由）
GET  /internal/status|hosts|history|alerts|incidents|uptime  # server 提供：仅 sidecar 服务凭证访问
POST /api/v1/register                      # 主机注册（一次性注册码，限速）
POST /api/v1/admin/auth                    # JWT
GET  /api/v1/admin/hosts                   # 主机元数据 CRUD（PATCH/DELETE）
POST /api/v1/admin/rules                   # 告警规则 CRUD + dry-run
POST /api/v1/admin/silences                # 静默管理
POST /api/v1/admin/maintenance             # 维护窗口
POST /api/v1/admin/probes                  # 外部探测 CRUD
POST /api/v1/admin/ai/ask                  # (可选) 转发 glow-ai，POST + SSE 流式（内容不进 URL/日志）
GET  /api/v1/admin/ai/usage                # (可选) AI token/费用
GET  /healthz                              # 自检：DB可写/聚合心跳
GET  /metrics                              # Prometheus（可选 feature）
```

- 旧路由（`/json/*`、`/detail`、`/map`、`/i`）一律不存在，不做重定向；SPA 使用新路由。
- OpenAPI：**Rust DTO + utoipa 为唯一 REST 契约源**；CI 生成 `openapi.json` 并 diff 检查无漂移；前端 `openapi-typescript` 从该文件生成；**不保留手写 spec**。
- 历史 API 示例响应：
```json
{
  "host": "h1",
  "granularity": 300,
  "points": [
    { "ts": 1767000000, "cpu_avg": 42.1, "mem_used": 2048,
      "network_out_delta": 123456, "net_quality": {...} }
  ],
  "next_cursor": "..."
}
```

### 7.5 查询服务（QueryService，内部使用；AI 侧经私有 HTTP API）

```rust
type ByteStream =
    Pin<Box<dyn Stream<Item = Result<Bytes, ServiceError>> + Send>>;
// 注：QueryService 以具体类型/泛型注入即可；仅当需要 Arc<dyn QueryService> 时再补 async_trait 解决对象安全。

pub trait QueryService: Send + Sync {
    async fn current_snapshot(&self) -> Result<Vec<HostSnapshot>>;
    async fn hosts_meta(&self, filter: &HostFilter) -> Result<Vec<HostMeta>>;
    async fn history(&self, q: HistoryQuery) -> Result<HistoryWindow>;
    async fn list_alerts(&self, q: &AlertQuery) -> Result<Vec<AlertState>>;
    async fn list_incidents(&self, q: &IncidentQuery) -> Result<Vec<Incident>>;
    async fn uptime(&self, q: &UptimeQuery) -> Result<UptimeReport>;
    async fn probe_status(&self, q: &ProbeQuery) -> Result<Vec<ProbeResult>>;
    async fn export_csv(&self, q: HistoryQuery) -> Result<ByteStream>;  // text/csv 分块流式
}
```

实现：`SqlQueryService`（只读连接池）+ `InMemory` 测试实现。**glow-ai 不依赖该 trait**——sidecar 通过私有 HTTP API（localhost/Unix socket）访问，绝不直接打开 SQLite。

### 7.6 外部探测（黑盒监控）

- `ProbeSpec`：`tcp://host:port`、`http(s)://url`（状态码/响应时间/关键字）、`ssl://host:port`（剩余天数）、`dns://name`。
- 独立探测调度任务（30s/60s，可配），超时与退避；结果写入 `probe_results` 并触发 `ProbeResult` 事件，进入与 agent 指标同一告警管线。
- 支持注释/启停（`enabled`）、按标签分组、通知渠道继承；cu/ct/cm 网络质量探测改造为通用 `Probe` 接口的一种实现。

---

## 8. 前端设计（基于 ServerStatus-Theme-Glow）

### 8.1 结论：把主题源码迁入主仓库 `web/`

理由：
- 当前主题仓库 `dist/` 与服务器 `web/` 拷贝已不同步（bundle 文件名不一致），人工拷贝必然漂移。
- greenfield 不要求双仓发布；单仓库可让 `build.rs`/CI 一步构建并嵌入。

迁移方式：
1. 把 `ServerStatus-Theme-Glow/src`、`package.json`、`vite.config.ts`、`tsconfig*.json`、`postcss.config.cjs`、`tailwind` 配置迁至 `ServerStatus-Glow/web/`。
2. 主仓库添加 `web/` 构建脚本（`Makefile`/`justfile`/`pnpm`）。
3. 服务器 `build.rs` 或 CI 先 `pnpm build`，产物复制至 `web/dist`（gitignore），再由 `rust-embed` 嵌入。
4. 主题仓库归档为历史仓库；若坚持双仓，改用 npm 包 + CI 拉取 release artifact。

### 8.2 前端目标结构

```text
web/
├── src/
│   ├── api/            # typed client（openapi-typescript 生成，无手写类型目录）
│   │   ├── http.ts     # fetch 封装：超时/重试/AbortController/错误规约
│   │   ├── generated.d.ts
│   │   └── endpoints.ts
│   ├── router/         # Dashboard / Status / Alerts / HostDetail / Admin / AI
│   ├── stores/         # Pinia：settings / servers / alerts / incidents / ai
│   ├── composables/    # usePolling, useHistory, useEChart, useFilter
│   ├── views/          # DashboardView / StatusPage / HostDetailView / AdminView
│   ├── components/
│   │   ├── ServerCard.vue / ServerItem.vue
│   │   ├── charts/StatusChart.vue   # echarts 封装（dataZoom/loading/empty）
│   │   ├── alerts/      # AlertPanel / IncidentTimeline / SilenceForm
│   │   ├── admin/       # HostManage / RuleEditor / ProbeForm / NotifyTest
│   │   ├── ai/          # AI 对话面板（SSE）
│   │   └── common/      # Progress/Bandage/StatusIndicator/SettingItem
│   ├── i18n/            # zh-CN / en-US 字典
│   ├── utils/
│   └── worker/timer.js
├── package.json
└── vite.config.ts
```

### 8.3 关键改进

| 现状问题 | 重构方案 |
|---|---|
| 请求逻辑全在 `App.vue` | 独立 `api/` + `usePolling` composable；组件只关心展示 |
| `serverHistory?: any` | `generated.d.ts` 导出 `HistoryPoint`、`HistoryWindow`；删除 any |
| 死代码（`fetchWithTimeout` 等） | 删除；统一超时/重试到 `http.ts` |
| `:key="index"` | 使用 `server.name` |
| 图表无 dataZoom、长区间不可读 | `StatusChart` 增加 `dataZoom`、`toolbox`、`loading`/`empty` 插槽 |
| 硬编码中文 | `vue-i18n`；`zh-CN` 默认 |
| 无错误态 | `ErrorBoundary` + 应用级错误提示 |
| localStorage 无版本 | `useLocalStorage` 增加 `version` 字段与迁移 |
| 无测试/无前端 CI | vitest + @vue/test-utils；CI 中 `pnpm lint && pnpm typecheck && pnpm test && pnpm build` |
| 无搜索/过滤/分组 | API 支持过滤参数；前端 `useFilter` + 分组标题（group/location/os/labels） |
| 无告警展示 | `views/AlertsView` + `AlertPanel` + `IncidentTimeline`；firing/恢复状态着色 |
| 无主机详情 | `HostDetailView`：历史曲线、磁盘历史、网络质量、事件时间线 |
| 无管理功能 | `AdminView`：主机/规则/静默/探测/通知测试 |
| 无暗色模式 | Tailwind 4 `dark:` 变体 + `prefers-color-scheme` + localStorage 覆盖 |
| 无 PWA | vite-plugin-pwa：安装、离线状态缓存 |
| 无公开状态页 | `StatusPage` 路由：免登录、大字号、无设置入口 |

### 8.4 数据流（前端）

```text
usePolling(1s) ──► GET /api/v1/status ──► store.servers
useHistory(granularity) ──► GET /api/v1/history?host=&from=&to=granularity
                                      └──► serverHistory（按 host 索引 Map）
AI 面板（可选）── SSE /api/v1/admin/ai/ask ──► append 流式文本
```

---

## 9. AI 助手（Mink 集成）设计

### 9.1 定位

`glow-ai` 为可选 sidecar，职责：
- 用户自然语言提问：查历史/对比周期/解释异常。
- `AlertTriggered` 自动生成摘要（供通知渠道附加）。

### 9.2 为什么独立 sidecar

- Mink 要求 Rust 1.94+；重构将全仓 MSRV 统一升级到 **1.94**（详见第 15 节），交叉编译目标通过 `rustup target add` 与升级后的 `cross` 镜像跟进。
- mink-core 依赖重（grep/image/reqwest/wasmtime 可选），嵌入会膨胀二进制与构建矩阵。
- 进程隔离提升安全边界：AI 故障不影响监控主链路。

### 9.3 具体设计

- 依赖：`mink-core`（`default-features=false, features=["runtime"]`）。
- 数据访问：**双向独立 API，两个监听面**（sidecar 不打开 SQLite）：
  ```text
  glow-ai ──GET──► server 内部读 API（127.0.0.1:9505 / unix:srv.sock，service-token-A）
                   GET /internal/status|hosts|history|alerts|incidents|uptime

  server  ──POST─► glow-ai summarize/chat API（127.0.0.1:9506 / unix:ai.sock，service-token-B）
                   POST /v1/summarize   （SSE 流式）
  ```
  两个监听使用**独立端口或独立 Unix socket、独立 service token（非 admin JWT）**，socket 文件权限 0600；server 在 outbox 消费侧调用 `POST /v1/summarize`，摘要回写 `incidents.ai_summary`。**`POST /v1/summarize`（命名可改 `/v1/chat`）细节推迟到 M6 定义，不影响核心重构。**
- `enabled_tools` 精确白名单：**禁用** Bash / Python / Write / Edit / SubAgent；工具实现为对上述内部 API 的只读封装。
- 会话：`with_session_layout(Isolated)`；每用户/每请求 session，带 idle 回收（参考 mink-server registry）。
- 成本：限流（每用户每分钟 N 次）、单 turn 上限、`UsageSummary` 上报到 `/api/v1/admin/ai/usage`。
- 鉴权：sidecar 使用独立 service token；server 管理端经 admin JWT 反向代理到 `POST /api/v1/admin/ai/ask`。
- 安全：主机 name/alias/labels/磁盘挂载点视为**数据**注入；系统提示词固定且声明只读；无网络写权限。

---

## 10. 客户端设计

```rust
trait Collector { fn sample(&mut self, cfg: &ClientConfig) -> Result<Sample>; }
trait Reporter  { async fn send(&mut self, sample: Sample) -> Result<()>; }
```

- 平台实现：`collector/linux.rs`、`freebsd.rs`、`macos.rs`、`windows.rs`。
- 探针：`probe/`（ping/网络质量/geoip）独立 trait，可 mock。
- 传输：`transport/http.rs` 唯一——HTTP `application/x-protobuf` + HMAC；统一重连/退避/jitter。
- **客户端序号约束**：`sample_seq` 作用域为 `(host_id, key_id)`；**新 key 从 1 开始**；seq 需**本地持久化**；Reporter 同一时刻**只能有一个在途请求**；本地 seq 丢失时重新注册或轮换 key，避免出现无法恢复的 400。
- 配置：`ClientConfig` 从 clap/env 合并；修掉 `--proxy` 未实现、URL panic、DNS 仅取首地址等问题。
- 插件化：`PluginCollector` 注册表——配置声明自定义采集器（如 shell 输出键值指标），服务端按 key 解析，无需 fork。
- 移除：Python client、`print_sysinfo` 空壳、空 feature、`--json`、gRPC transport。

---

## 11. 构建 / CI / 发布

| 项目 | 方案 |
|---|---|
| 前端构建 | Node 22 LTS + pnpm 10：`pnpm install && pnpm lint && pnpm typecheck && pnpm test && pnpm build`，产物入 `web/dist` |
| OpenAPI 契约 | `utoipa` 生成 `openapi.json` → `openapi-typescript` 生成前端类型；CI diff 检查生成文件无漂移 |
| Schema 校验 | CI 在空库执行 `schema.sql` + `PRAGMA foreign_key_check`；破坏性变更必须带新迁移 |
| 前端依赖升级 | 按 15.3 分批 `pnpm up --latest`；大版本（tailwind4/TS7/vite8）独立里程碑 |
| MSRV | CI 双 job：stable 1.96 构建 + MSRV 1.94（`cargo +1.94 check --workspace`） |
| 后端依赖升级 | 按 15.2 分批 `cargo update -p <crate>`；axum0.8/rusqlite0.40/reqwest0.13 单独里程碑（tonic 已删除，不在升级范围） |
| proto 生成 | CI 安装 `protoc`（apt 或 setup-protoc），替代 `protobuf-src` 源码编译 |
| 后端检查 | `cargo fmt --check && cargo clippy --workspace --all-targets -- -D warnings && cargo nextest run` |
| 测试矩阵 | linux x86_64/aarch64、macOS aarch64、Windows x86_64（server/collector） |
| glow-ai | 独立 job：默认关闭；构建时用 `--features ai` 或独立 bin |
| 发布 | server/collector 二进制 + deb/rpm + docker 多架构；`sha256sum` 清单 |
| Docker | 非 root、`HEALTHCHECK`、`compose.yaml`（挂载 `stats.db`、config、certs），compose profile `ai` 启用 glow-ai |

移除旧物：jinja 页面、`/json/*`、`status.sh` 一键脚本、heroku、`.drone.yml` 等。

---

## 12. 测试策略

| 层级 | 内容 |
|---|---|
| 单元（server-core） | config 校验、domain、聚合算法（**虚拟时间/fixture 验证 1h/1d，不等真实时间**）、HMAC 规范化签名、时间戳偏差、seq 去重 |
| 单元（collector） | Collector trait 的 mock 平台实现；重连/退避 |
| 集成（server） | axum oneshot 路由/鉴权/history;HTTP protobuf ingest；**入队后提交前崩溃（无 ack）**、writer 队列满、DB busy；聚合/清理期间持续上报；outbox 重启恢复、重复发送与最大重试；HMAC 重放/过期时间戳/序列号重复；**乱序/跳跃 seq、告警 pending 重启恢复、高/低优先级调度（聚合不阻塞 ingest）** |
| Schema 契约 | 空库执行 `schema.sql` + `PRAGMA foreign_key_check`；OpenAPI 生成 diff 无漂移 |
| 集成（web） | vitest + 组件测试（ServerCard/StatusChart/api 层，类型来自 generated.d.ts） |
| e2e | 起 server + collector，采集 5 分钟，断言 `/api/v1/history` 数据与磁盘历史 |
| 容量测试（发布前） | 按 `docs/CAPACITY.md` 在正式发布或出现实际性能问题时执行；**不阻断 M0/M1**，不设通过门槛 |
| AI（glow-ai） | mock `LlmBackend` + fixture，验证只读工具白名单、service token 与私有 API 方向 |

---

## 13. 实施里程碑（M0-M6，垂直切片）

| 里程碑 | 内容 | 交付物 |
|---|---|---|
| M0 | **需求冻结**：protobuf 定义、OpenAPI 契约、初始 Schema v1（含 **host_credentials 凭证模型**）、HMAC 签名/防重放协议定义；容量测试**方案**（非验收条件）写入 `docs/CAPACITY.md` | 可执行契约与容量基线 |
| M1 | 最小 server-core：**双优先级队列 + dispatcher（high→low）** → 串行短事务 **DB writer**（oneshot 确认）+ 只读连接池 + QueryService + HTTP protobuf ingest | 最小可运行核心 |
| M2 | collector（trait + 平台实现 + HMAC）+ **主机注册/预置凭证** + status/history API + **最小 SPA**（类型来自 M0 OpenAPI） | 首个端到端版本 |
| M3 | 规则告警引擎 + Incident + 通知 outbox（(idempotency, channel) 幂等/重试/最终状态）+ 维护窗口 | 可靠告警闭环 |
| M4 | 管理（主机/规则/静默/探测/用户）+ 外部探测 + 权限与审计 | 管理能力完整 |
| M5 | 高级前端（过滤/详情/暗色/i18n/状态页/PWA）+ 导出/报表 + /healthz + /metrics + 依赖升级收尾 + 发布 | 可运营正式版 |
| M6 | glow-ai（Mink）可选模块 + SSE（经双向私有 API / outbox 交互） | AI 诊断能力（可选） |

> 每个里程碑只要求**新系统内部自洽**：不与旧版本联调，不承担旧数据导入、旧协议兼容或旧 URL 重定向。

---

## 14. 关键决策表（需拍板）

| 决策 | 建议 | 备选 |
|---|---|---|
| 主存储 | SQLite（WAL） | (不推荐) DuckDB 主库 |
| 前端归属 | 主题源码迁入主仓库 `web/` | 独立 npm 包 + CI 拉取 |
| AI 集成 | 独立 `glow-ai` sidecar（只读工具） | 内嵌 mink-core（不推荐） |
| 上报协议 | protobuf + HMAC | 保留 JSON/Basic（不推荐） |
| MSRV | 全仓统一 `rust-version = "1.94"`；CI 用 stable 1.96（本机已验证）+ 1.94 MSRV job | 保守：server/collector 1.76+（放弃与 mink 同仓统一） |
| 旧 API | 全部移除：不迁旧库、不保留旧 URL/协议/参数、无重定向 | 保留兼容层（违背前提） |
| gRPC | **整体删除**（代码/依赖/测试/发布矩阵） | 以 feature 门控（不采用） |
| DuckDB | 不引入；未来 Parquet 导出 | 立即集成（成本高、收益低） |
| 告警引擎 | 规则化（阈值+持续+恢复+冷却+静默） | 模板预警（维持现状） |
| 外部探测 | TCP/HTTP/SSL/DNS（server 内 job） | 不做（仅 agent 采集） |
| 状态页 | 公开只读 `/status` | 不做 |
| 多用户 | 多 admin + API key + 组级 token（轻量） | 单 admin |
| 依赖升级 | 全仓 MSRV 1.94 + 依赖大版本分批升级 | 维持 1.76 / 旧版本 |
| 复杂度裁剪 | 按第 17 节执行（删 rhai/双协议/服务端渲染/多轨道发布） | 保守保留（维护成本高） |

---

## 15. 依赖与工具链升级

> 目标：全面升级 Rust 工具链、后端 Rust 依赖、前端 npm 依赖与 CI 工具链。版本“目标值”为本文档撰写日从 crates.io / npm registry 查询的 latest，**执行时以 `cargo update` / `pnpm up` 实际解析为准**，并分批提交、分批验证。

### 15.1 Rust 工具链与 MSRV 策略

- 本机已验证：`rustc 1.96.0` / `cargo 1.96.0`（2026-05-25）；`node v25.2.1` / `pnpm 10.26.2`。
- 现状：`server`、`client` 声明 `rust-version = "1.76"`；`mink-core` 要求 Rust 1.94+。
- **决策：workspace 统一 `rust-version = "1.94"`**（对齐 mink 下限；CI 用 stable 1.96 构建 + 1.94 MSRV job 双重覆盖）。
- 交叉编译目标：`x86_64/aarch64-unknown-linux-musl`、`aarch64-linux-android`、`armv7-linux-androideabi`、`armv7-unknown-linux-musleabihf`、`x86_64-pc-windows-msvc`、`aarch64/x86_64-apple-darwin`、FreeBSD。升级后需同步：
  - `rustup target add <target>`；升级 `cross`（从 git 安装）与容器镜像；
  - 验证 `protoc` 交叉编译路径（`protobuf-src` 仅保留给无 protoc 的交叉场景）。
- 风险与对策：依赖大版本升级存在 API 破坏（见 15.2），按「一 crate 一批提交 + 全量测试」推进，避免一次 `cargo update` 全量升级。

### 15.2 Rust 后端依赖升级基线

| 类别 | 依赖 | 现状 | 目标 | 备注 |
|---|---|---|---|---|
| Web | axum | 0.7.4 | **0.8.9** | 路由参数语法变化（`/:path` → `/{*path}`）；Handler/Extractor 部分调整 |
| Web | axum-extra | 0.9 | **0.12.6** | 与 axum 0.8 配套 |
| Web | tower-http | 0.5 | **0.7.0** | CORS/Trace 层 API 微调 |
| 异步 | tokio | 1（现状） | **1.53.1** | aligned |
| 异步 | tokio-stream / futures / futures-util | 0.1 / 0.3 | 0.1.19 / 0.3.34 | aligned |
| HTTP | hyper | 1.2 | **1.11.0** | 由 axum/tower 传递锁定 |
| gRPC | tonic / tonic-build | 0.11 | —（**删除**） | gRPC 整体移除：代码、依赖、测试、发布矩阵均不保留 |
| gRPC | prost / prost-types | 0.12 | **0.14.4** | 保留：HTTP protobuf 解码仍需 prost |
| DB | rusqlite | 0.28 | **0.40.2** | bundled SQLite 升级；API 基本兼容 |
| DB | r2d2 ＋ r2d2_sqlite | 无 | **0.8.10 / 0.35.0** | 新增：**只读连接池**（写由单一 DB writer 独占，不使用池写入） |
| DB（备选） | sqlx | 无 | **0.9.0** | 备选：异步迁移、编译期 SQL；若选 r2d2 则不引入 |
| HTTP 客户端 | reqwest | 0.11 | **0.13.4** | API 有破坏性变化（TLS、异步）按新文档迁移 |
| TLS | rustls / tokio-rustls / rustls-pemfile / webpki-roots | 0.23 / 0.26 / 2 / 0.26 | **0.23.43 / 0.26.4 / 2.2.0 / 1.0.9** | aligned |
| 校验 | clap | 4.5 | **4.6.6** | derive API 不变 |
| 时间 | chrono | 0.4 | **0.4.45** | aligned |
| 序列化 | serde / serde_json | 1.0 | **1.0.229 / 1.0.151** | aligned |
| 配置 | toml | 0.8 | **1.1.4** | `toml::from_str` 可用；注意 spec 版本变化 |
| 错误 | thiserror | 无 | **2.0.20** | 新增：领域/service typed error |
| 错误 | anyhow | 1 | **1.0.104** | 仅保留在 bin 入口 |
| ID/URL | uuid / url | 1.7 / 2.5 | **1.26.0 / 2.5.8** | aligned |
| JWT | jsonwebtoken | 9.2 | **11.0.0** | `exp` 改用 `i64/u64`；Claims/Validation API 检查 |
| 邮件 | lettre | 0.11 | **0.11.23** | aligned |
| 模板 | minijinja | 1.0 | **2.24.0** | 模板 API 与错误类型有变化 |
| 资源 | rust-embed / mime_guess | 8.3 / 2 | **8.12.0 / 2.0.5** | aligned |
| 系统信息 | sysinfo | 0.30 | **0.39.6** | Networks/Disks API 有变化，采集层需适配 |
| 状态容器 | dashmap | 无 | **6.2.1** | 新增：StateStore 高并发读 |
| 日志 | tracing / tracing-subscriber | 无 | **0.1.44 / 0.3.23** | 新增：结构化日志（替代 pretty_env_logger） |
| 指标 | prometheus | 无 | **0.14.0** | 新增：/metrics（可选 feature） |
| OpenAPI | utoipa / utoipa-axum | 无 | **5.5.0 / 0.2.0** | 新增：生成 OpenAPI 供前端类型 |
| 密码 | argon2 | 无 | **0.6.0** | 新增：admin 密码哈希 |
| 导出 | csv | 无 | **1.4.0** | 新增：CSV 导出 |
| 导出（可选） | parquet | 无 | **59.2.0** | 可选：Export-Parquet 工具 |
| AI | mink-core | 无 | **0.5.0** | 仅 glow-ai 依赖（runtime feature） |

### 15.3 前端依赖升级基线

| 依赖 | 现状 | 目标 | 备注 |
|---|---|---|---|
| vue | ^3.3.4 | **3.5.42** | aligned |
| vite | ^4.4.11 | **8.2.2** | 需 Node ≥ 20.19 / 22.12+；CI 建议 Node 22 LTS |
| @vitejs/plugin-vue | ^4.4.0 | **6.0.8** | 与 Vite 8 配套 |
| vue-echarts | ^6.6.1 | **8.1.0** | 需要 echarts 6 |
| echarts | ^5.4.3 | **6.1.0** | 大版本，图表 API 检查 |
| @vueuse/core | ^10.5.0 | **14.4.0** | aligned |
| typescript | ~5.2.2 | **7.0.2** | 若生态未完全就绪，可先钉 5.8+ 并记录降级原因 |
| tailwindcss | ^3.3.3 | **4.3.3** | CSS-first 配置 + `@tailwindcss/vite`，迁移成本最高 |
| vue-tsc | ^1.8.18 | **3.3.11** | 与 TS7 配套 |
| vitest | 无 | **4.1.11** | 新增：单测 |
| @vue/test-utils | 无 | **2.5.0** | 新增：组件测试 |
| pinia | 无 | **4.0.3** | 新增：状态管理 |
| vue-router | 无 | **5.3.0** | 新增：Dashboard/Status/Admin/Alerts 路由 |
| vue-i18n | 无 | **11.4.10** | 新增：zh/en |
| openapi-typescript | 无 | **7.13.0** | 新增：从 OpenAPI 生成类型 |
| @antfu/eslint-config | ^0.43.1 | **9.3.0** | 与 eslint 10 配套 |
| eslint | ^8.51.0 | **10.9.1** | flat config 迁移 |
| postcss / autoprefixer | ^8.4 / ^10.4 | **8.5.26 / 10.5.4** | aligned |
| unplugin-auto-import | ^0.16.6 | **21.1.0** | aligned |
| unplugin-vue-components | ^0.25.2 | **32.1.0** | aligned |
| @types/node | ^18.18.4 | **26.4.0** | aligned |

> 前端升级顺序建议：`vue/vue-use` → `vite/plugin-vue` → `echarts/vue-echarts` → `tailwind 4` → `typescript/vue-tsc` → 新增 pinia/router/i18n/测试。每步单独 commit 并跑 `pnpm lint && pnpm typecheck && pnpm build`。

### 15.4 工具链与 CI 基线

- 语言：rustup stable（1.96）+ MSRV 1.94 job；Node 22 LTS + pnpm 10。
- 生成：protoc ≥ 3.21（apt 或 setup-protoc）；移除 `protobuf-src` 源码编译路径（仅交叉构建保留）。
- 测试：cargo-nextest、vitest、Playwright（可选 e2e）。
- 打包：cargo-deb、cargo-generate-rpm、docker buildx。
- CI Actions：`dtolnay/rust-toolchain`、`Swatinem/rust-cache`、`docker/build-push-action@v6`、`softprops/action-gh-release`、`actions/upload-artifact@v4`；**删除所有 `actions-rs/*`**。
- 本地检查：`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`pnpm lint && pnpm typecheck && pnpm test`。

### 15.5 升级执行策略

1. 每个 crate/组件一批：`cargo update -p <crate>` → 修编译 → `cargo fmt/clippy/test` → 单笔 commit。
2. 前端：`pnpm up --latest <pkg>` 分批；lockfile 提交；每批跑 lint/typecheck/build。
3. 大版本（axum 0.8、rusqlite 0.40、reqwest 0.13、sysinfo 0.39、tailwind 4、TS7）单独一个里程碑记录迁移备注。
4. 升级完成后在 `docs/CHANGELOG-DEPS.md` 记录：目标版本、迁移点、验证命令。

---

## 16. 附录：现状问题清单（供 M0-M6 排期参考）

| # | 问题 | 位置 | 责任里程碑 |
|---|---|---|---|
| 1 | 历史查询 LIMIT+ASC 截断、无磁盘历史 | server/src/db.rs L487-580 | M1 |
| 2 | 单 Mutex 串行、聚合/VACUUM 阻塞写 | server/src/db.rs L10-12, L479-485 | M1 |
| 3 | async 中阻塞 sync send | server/src/stats.rs L224/325/385 | M1/M2 |
| 4 | 前端无 API 层、类型漂移 | Theme-Glow/src/App.vue、types/index.ts | M2 |
| 5 | 前端 dist 与服务器 web 不同步 | 两仓库 dist 文件名不一致 | M2 |
| 6 | 默认弱口令、CORS Any、/i 头注入 | config.toml、server/src/main.rs、http.rs | M2 |
| 7 | print_sysinfo 空壳、proxy 未实现 | client/src/sys_info.rs L425-431、main.rs | M2 |
| 8 | docker-compose 挂载 stats.json 且无卷 | docker-compose.yml | M5 |
| 9 | CI 仅 dev 分支、actions-rs 废弃、protoc 源码编译 | .github/workflows/* | M5 |
| 10 | 无测试、DB 使用 CWD 文件 | 全局 | 各里程碑 |
| 11 | 规则告警引擎缺失（仅模板内阈值） | config.toml custom_tpl | M3 |
| 12 | 无 Incident/可用性/维护窗口/状态页 | 全局 | M3 |
| 13 | 主机元数据不可管理、动态注册仅内存 | server/src/config.rs、stats.rs | M2 |
| 14 | 无外部探测（TCP/HTTP/SSL/DNS） | 全局 | M4 |
| 15 | 单 admin、无审计、无只读 token | server/src/auth.rs、jwt.rs | M2 |
| 16 | 无导出/报表/备份 | 全局 | M5 |
| 17 | 无 /healthz、/metrics；日志为 eprintln | 全局 | M5 |
| 18 | 依赖与 MSRV 老旧（1.76；axum0.7/tonic0.11/vite4/tailwind3） | Cargo.toml、Theme-Glow/package.json | M5 |
| 19 | rhai 脚本引擎 + 5 个 webhook 示例，安全面大 | server/src/notifier/webhook.rs | M5 |
| 20 | 服务端 jinja 双渲染（detail/map/detail_ht）+ prettytable | http.rs、web/jinja | M2 |
| 21 | 双上报协议（gRPC+HTTP/JSON）与 30+ CLI 参数 | server/grpc.rs、client/src/main.rs | M2 |

---

## 17. 精简与去复杂化（原项目复杂度裁剪）

> 原则：**轻量优先**——一个进程、一份协议、一套模板、一条渲染路径、一条发布路径。
> 删除优先级：攻击面 > 维护成本 > 构建成本 > 功能重叠。
> 保留：采集/状态/历史/告警/通知/管理页；其余按本表裁剪或收敛。

### 17.1 移除清单（Remove）

| 移除项 | 现状位置 | 复杂度来源 | 替代/简化后 |
|---|---|---|---|
| rhai 脚本引擎（webhook） | server/src/notifier/webhook.rs | 脚本编译/执行、安全面大 | 内置渠道预设（discord/slack/bark/wechat/generic）+ minijinja 模板；删除 rhai 依赖 |
| 5 个手写 webhook 脚本示例 | config.toml `[webhook]` | 配置臃肿、难维护 | 每种渠道一个 openapi 风格 JSON 预设 + 用户自定义模板 |
| 服务端 jinja detail/map/detail_ht 页 | web/jinja/*.jinja.html、server/src/http.rs | 双渲染路径、prettytable 终端表格 | 全部交给 SPA 路由（`/hosts/:id`、`/status`）；删除 prettytable 与服务端渲染 |
| gRPC 上报 | server/src/grpc.rs、client/src/grpc.rs | 双传输 + 双鉴权 + 构建矩阵 | **整体删除**：代码、tonic/tonic-build 依赖、测试、发布矩阵删除；**保留 prost/prost-build**（HTTP protobuf 生成 Rust 类型需要） |
| JSON 上报 | client `--json`、server decode | 双反序列化路径 | **删除**；无任何 JSON 调试/生产通道 |
| `/i` 初始化脚本生成器 | server/src/http.rs `init_client`（30+ 查询参数） | 参数矩阵 + shell 拼接 + 注入面 | 固定模板：仅 `-a/-p/--interval/--lite`；注册凭证由 token 携带 |
| Python client / ESXi client | client/stat_client*.py | 第二套实现 | **删除**；官方仅 Rust client，不再提供第二实现 |
| maturin / PyPI wheels | server、client pyproject；release.yml wheels | 打包双轨 | 仅原生二进制 + deb/rpm + Docker |
| drone CI | .drone.yml、.drone.manifest.tmpl | 双 CI 体系 | 删除，仅保留 GitHub Actions |
| heroku 部署物 | heroku/* | 另一部署面 | 删除（systemd + Docker 已覆盖） |
| status.sh 一键脚本（688 行） | scripts/status.sh | 依赖上游 release、bash 逻辑重 | 删除；提供 systemd units + compose + Makefile |
| UPX 压缩 | release.yml | 跨平台不稳定 | 删除；用 `strip` + `lto` + `opt-level=z` |
| Android/armv7 全量构建矩阵 | release.yml | 交叉工具链负担 | 默认矩阵收敛为 linux x86_64/aarch64、macOS aarch64、Windows x86_64；Android 作为可选 job |
| CORS Any | server/src/main.rs | 开放跨域 | 同源或显式白名单 |

### 17.2 简化清单（Simplify）

| 现有复杂设计 | 简化后 |
|---|---|
| 5 个 notifier 配置节各自重复 online/offline/custom 模板 | 通用 `NotifierConfig`：`channels: [{type, enabled, templates:{online, offline, alert}}]`；内置默认模板 |
| 全局 `G_CONFIG` / `G_STATS_MGR` OnceCell | Axum `State` 注入 `AppState`（config、db、query、notify、alert_engine） |
| StatMgr 三条 sync_channel + 多线程 | 单一 `tokio::sync::mpsc` + 固定写线程；无阻塞 send |
| `HostStat` 60+ 字段 + 多种 `#[serde]` 换名 | `StatSample`（协议）+ `HostSnapshot`（状态）+ `StatsRow`（存储）三类清晰模型 |
| Config 内 `hosts_map/hosts_group_map/pos/weight/latest_ts` 运行时字段 | TOML 仅作种子；`HostMeta` 持久化到 DB，运行时只读缓存 |
| 历史粒度启发式（`range > 86400` 等） | 请求显式 `granularity`；服务端降采样；删除 `LIMIT 1000` 截断逻辑 |
| 前端 ServerCard + ServerItem 双组件、grid/flex/list 三布局 | 单 `HostCard` + grid/list 两布局（CSS 切换），删除重复模板 |
| 前端 worker 轮询 + 多 fetch 开关 + 死代码 | `usePolling` composable；删除 `fetchWithTimeout/MAX_RETRY/requestInProgress` 等 |
| 客户端 30+ CLI 参数 | `client.toml` + 约 8 个覆盖 flag（addr/token/interval/iface/exclude-iface/online/lite/debug） |
| 4 个 notifier 各自实现 `notify()` | 公共 `Notifier` trait + channel adapter；消息构造共用 minijinja 模板 |

### 17.3 保留但收敛

- minijinja 模板：保留（通知、状态页文案），删除 rhai。
- TLS / mTLS：保留，直接定义新配置 `http_tls`（`off/tls/mtls`），不沿用旧 `grpc_tls` 名称或映射。
- vnstat 月度流量：**已实现（M5 后补）**：客户端 `vnstat` 模式（JSON 优先/文本回退，Linux/FreeBSD/macOS 路径探测），服务端 `vnstat_monthly` 为月流量唯一事实源，不参与 raw/agg 的 MAX/SUM 派生。
- 网络质量探测（cu/ct/cm）：**可选，默认关闭**；客户端 `net_quality = true` 或 `--net-quality` 开启，关闭时不启动探测线程、不产生外连。
- hosts_group 动态注册：保留；从内存改为 DB 持久化。
- `/detail`、`/map`、`/json/*`、`/i` 旧 URL 一律不存在（不重定向）；信息由新 SPA 路由 `/hosts`、`/status`、`/admin` 承载。

### 17.4 复杂度预算（验收标准）

| 维度 | 现状 | 目标 |
|---|---|---|
| Rust 依赖 | rhai、prettytable、多套模板 | 移除 rhai / prettytable；通知依赖减半 |
| config.toml | 329 行、5 个通知节 | ≤ 原一半；通知一段式声明 |
| 服务端模块 | 16 个 | ~10 个（app/api/ingest/state/notify/storage/domain/config） |
| 上报协议 | gRPC + HTTP/JSON | HTTP protobuf（无 JSON、无 gRPC） |
| 前端组件 | 双卡片组件 + 3 布局 | 单卡片组件 + 2 布局 |
| CI | 3 workflows + drone + upx + Android 矩阵 | 2 workflows、4 默认目标 |
| 客户端参数 | 30+ | 8 个 flag + toml |

### 17.5 风险与回滚

- 无任何兼容面：gRPC、JSON、jinja、rhai、Python、maturin 删除即不存在，不以 feature/debug 通道保留。
- 上线前在发布说明中写明「全新安装」：旧部署需重建配置与客户端，不下发迁移工具。
- 运行时可靠性由 outbox 保证：告警/通知先落库再消费，进程重启不丢任务。
- webhook 预设：从现有脚本文案翻译为最小 JSON 模板，文档给出 discord/slack/bark/wechat 等价示例。

---

## 18. 实现状态（进度追踪）

> 与 README 里程碑同步维护；每个阶段完成时更新本节，避免文档-实现漂移。

| 里程碑 | 状态 | 证据 / 备注 |
|---|---|---|
| M0 契约 | ✅ | `crates/protocol`（proto/HMAC/seq policy 已知向量测试）、`schema/schema.sql`(v1) |
| M1 server-core | ✅ | 双队列 writer（high→low biased）、单 writer 短事务 + oneshot、只读连接池（`read_pool_size` 上限）、级联聚合（虚拟时钟 fixture） |
| M2 collector + 注册 + API + SPA | ✅ | `scripts/smoke.sh`、`scripts/e2e.sh`（CI 内）；注册码 v2 落库（重启不复活）+ 按 IP 限速 |
| M2 收口 | ✅ | `/api/v1/alerts`·`/incidents` 默认查询 200；`--dev-insecure` 显式 `dev-insecure-pass`；Docker 端口统一 8080 + `.dockerignore`；清理按 1000 行/批；聚合心跳供 `/healthz` |
| 契约 | ✅ | `glow-server --openapi` → `openapi.json` → `web/src/api/generated.d.ts` → `web/src/api/types.ts` 派生；CI diff 门禁；新增 `/api/v1/admin/channels`、export `format` 校验 |
| P0 正确性修复 | ✅ | CSV 导出 cursor 死循环修复（>limit 测试）；告警 cooldown 语义（恢复冷却内不重发/不写 outbox）；聚合 `latency_max`/`custom max_value` 真实 MAX；macOS 内存 KiB 统一；smoke 临时配置隔离 |
| P1 告警与安全闭环 | ✅ | 内置 `log`/`webhook`（可选 HMAC-SHA256）渠道 + outbox 端到端；外部探测告警（`probe_ok`/`probe_latency_ms`/`probe_cert_days`，schema v5 `probe_alert_state`）；SSL 证书到期解析；登录按 IP 失败限速/恒定时间比较/TLS+反代真实 IP；`group_scope` 按 host 分组过滤；默认配置/compose 泄露面收敛 |
| P2 可靠性与数据质量 | ✅ | 协议 `seq_reset` 显式重置（兼容旧客户端）；聚合读上级 `agg_disk_stats` + 缺口 bucket 重试 + 迟到回溯；uptime 按 bucket 对齐/排除未完成 bucket/MTTR 仅已关闭事故；collector 401 退避指引与 async sleep 清理；历史多主机 cursor/updated 修正；探测复用全局 client + 响应体限制 + 超时并发边界 |
| P3 产品化与工程收尾 | ✅（i18n/PWA 除外） | `/metrics` 增加队列深度/写延迟直方图/429/outbox 积压/聚合滞后/清理心跳；`/healthz` DB 可写+清理心跳；管理面板规则编辑/启停/渠道勾选、主机/探测编辑；`/api/v1/admin/channels` 只读渠道列表；报表页（可用性/历史点/CSV 导出）；事故详情；`http.ts` 空响应修正 |
| M3 告警引擎 / Incident / outbox | ✅ | 规则 CRUD+dry-run；`pending/firing/recovered` 状态机（重启恢复）；cooldown/flapping/silence/maintenance；NodeDown/NodeUp Incident；outbox 幂等/指数退避/notification_log；内置 `log`/`webhook` 渠道适配器；`glow-server-core/tests/alert_engine.rs`、`scripts/e2e.sh` |
| Schema 迁移 | v1→v5 | v2 注册码落库；**v3 修复 `alert_transitions` 的 `WITHOUT ROWID + INTEGER PRIMARY KEY` 不自增缺陷**；v4 `vnstat_monthly`；v5 `probe_alert_state`/`probe_alert_transitions`（探测告警状态） |
| M4 管理 CRUD / 探测 / 审计 | ✅（后端） | hosts/rules/silences/maintenance/users/API key CRUD；argon2 登录 + 角色（viewer + `group_scope` 分组过滤）；`audit_log` 记录全部 admin 写；探测 runner（tcp/http/dns/ssl 握手，SSL 证书到期 `cert_days_left` 解析）；探测/登录/注册限速、恒定时间口令、反代信任策略 |
| M5 metrics/导出/备份/TLS | ✅ | `/metrics`（计数/队列/写延迟直方图/429/outbox 积压/聚合滞后/清理心跳）；`/healthz`（DB 可读+可写+聚合/清理心跳）；export 4 种 kind（仅 csv）；VACUUM INTO 每日备份；TLS off/tls/mtls（本地自签证书验证通过） |
| 前端管理页 / 高级前端 | ✅（i18n/PWA 除外） | hash 路由 仪表盘/告警/状态页/报表/管理；搜索+分组过滤；告警面板/事故详情；主机详情抽屉；管理页规则编辑/启停/渠道勾选、主机/探测编辑、用户/静默/维护/审计；暗色模式；dataZoom；报表页；i18n/PWA 后置 |
| vnStat 月流量（可选） | ✅ | 协议 v27-31；客户端 `crates/collector/src/vnstat.rs`（JSON/文本、多接口、缓存线程）；schema v4 `vnstat_monthly`；`servers[].vnstat`；`scripts/vnstat-e2e.sh` |
| 交叉构建 | ✅ | `make cross`：x86_64-unknown-linux-musl（静态 ELF）+ x86_64-unknown-freebsd（FreeBSD 14 ELF）；FreeBSD 采集器改为 sysctl/getifaddrs/getfsstat 原生实现，去掉 sysinfo 依赖 |
| ZFS 展示口径 | ✅ | FreeBSD/Linux 检测到 ZFS 时改用 `zpool list -Hp` 的**池级**容量，跳过数据集挂载点（`zpool` 不可用则告警一次并跳过数据集） |
| OS 图标 | ✅ | `web/public/image/os/*.svg` 来自 `ServerStatus-Theme-Glow/public/image/os`；`labels.os` → `sys_info.os_name` 回退映射，仅图标 |
| M6 glow-ai | 本期不做 | 设计 §9；需单独确认 |
