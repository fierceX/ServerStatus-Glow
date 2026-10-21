#!/bin/sh
# 生成 OpenAPI 契约（唯一 REST 契约源：Rust DTO + utoipa）与前端类型。
# CI 用 `git diff --exit-code` 检查契约漂移（设计 §11）。
set -eu
cd "$(dirname "$0")/.."

cargo run -q -p glow-server -- --openapi > openapi.json
( cd web && pnpm -s gen:types )
echo "openapi.json + web/src/api/generated.d.ts updated"
