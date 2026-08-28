# 构建阶段
FROM rust:1.96-bookworm AS rust
WORKDIR /app
COPY . .
RUN cargo build --release -p glow-server -p glow-collector

# 前端阶段
FROM node:22-bookworm AS web
WORKDIR /app
COPY web/package.json web/pnpm-lock.yaml* web/ ./
RUN corepack enable && pnpm install --frozen-lockfile 2>/dev/null || pnpm install
RUN pnpm build

# 运行时（非 root；HEALTHCHECK）
FROM debian:bookworm-slim
RUN useradd -r -u 10001 glow && apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /data
COPY --from=rust /app/target/release/glow-server /usr/local/bin/glow-server
COPY --from=rust /app/target/release/glow-collector /usr/local/bin/glow-collector
COPY --from=web /app/dist /usr/share/glow/web
COPY config.toml /data/config.toml
RUN mkdir -p /data/certs && chown -R glow:glow /data
USER glow
EXPOSE 8080
# 配置校验通过即健康（配置最终由 compose 注入 secrets）
HEALTHCHECK --interval=30s --timeout=5s --retries=3 CMD ["/usr/local/bin/glow-server", "--config", "/data/config.toml", "--config-test"]
CMD ["/usr/local/bin/glow-server", "--config", "/data/config.toml"]
