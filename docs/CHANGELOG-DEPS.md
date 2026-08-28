# 依赖基线（REFACTOR_DESIGN.md §15 执行记录）

- 工具链：rustc 1.96.0（stable 构建）/ 1.94.0（MSRV job）；node 22 LTS + pnpm 10（本地 25/10.26 亦可）。
- protoc：0.33（CI: protobuf-compiler）；prost-build 0.14.4 直接编译（无 tonic / protobuf-src）。
- 后端：axum 0.8.9、rusqlite 0.40.2（bundled）、reqwest 0.13.4、jsonwebtoken 11.0.0、
  utoipa 5.5.0、tokio 1.53、toml 1.1.4、clap 4.6.6、tracing-subscriber 0.3.23。
- **sysinfo 0.39.6 → 0.38.4（MSRV 偏差记录）**：0.39.x 要求 rustc ≥ 1.95，与全仓 MSRV 1.94 冲突；
  回退到 0.38.4（API 兼容本站点所需调用：refresh(bool)/cpu_usage/Disks/Networks）。
- 前端：vue 3.3+、vite 4.4、tailwind 3.3、typescript 5.2（M5 按 15.3 分批升级：vite8/tailwind4/TS7 单独里程碑）。
  已移除：tonic / tonic-build / rhai / prettytable / minijinja（模板）/ protobuf-src。
- 验证命令：`cargo fmt --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace`；
  `cargo +1.94.0 check --workspace`；`cd web && pnpm install && pnpm lint && pnpm typecheck && pnpm build`。
