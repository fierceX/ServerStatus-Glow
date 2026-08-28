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
- `GET /api/v1/status|hosts|history|alerts|incidents|uptime`
- `GET /api/v1/export?format=csv` — text/csv 分块流式
- `GET /healthz`、`GET /openapi.json`
- `GET /internal/*` — 仅 service token（`x-service-token`），供未来 glow-ai 只读使用

## 构建与测试

```bash
make fmt-check && make clippy && make test   # rust 门禁
make web-build                              # pnpm install + build
make smoke                                  # 端到端冒烟
```

- MSRV：1.94（CI：stable 1.96 + 1.94 双 job）
- 数据库：初始 Schema v1（`schema/schema.sql`，`PRAGMA user_version` 演进）；
  **全新安装**，不兼容、不迁移旧 `stats.db`。
- 容量测试方案：`docs/CAPACITY.md`（发布前执行，非 M0/M1 门槛）。

## 里程碑

M0 契约（proto/HMAC/Schema v1）✅ M1 server-core（双队列 writer/只读池/级联聚合/QueryService/ingest）✅
M2 collector + 注册 + status/history API + 最小 SPA ✅
M3 告警引擎/Incident/outbox（表与空列表 API 就绪，引擎待交付）◻ M4 管理 CRUD/外部探测/审计 ◻
M5 高级前端/导出报表/healthz+metrics ◻ M6 glow-ai（Mink sidecar）◻

## 许可

Apache-2.0（见 LICENSE）。
