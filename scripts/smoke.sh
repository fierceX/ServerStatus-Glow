#!/bin/sh
# 冒烟测试：空目录 → 启动 → /healthz → 注册 → 签名上报 → /api/v1/status
set -eu
DIR=$(mktemp -d)
trap 'kill $PID 2>/dev/null || true; rm -rf "$DIR"' EXIT
export SSR_MASTER_KEY=smoke-master-key
cat > "$DIR/config.toml" <<EOF
http_addr = "127.0.0.1:18080"
db_path = "$DIR/stats.db"
registration_codes = ["smoke-code"]
EOF
./target/debug/glow-server --config "$DIR/config.toml" --dev-insecure > "$DIR/server.log" 2>&1 &
PID=$!
sleep 1
curl -fsS http://127.0.0.1:18080/healthz > /dev/null
REG=$(curl -fsS -X POST http://127.0.0.1:18080/api/v1/register -H 'content-type: application/json' -d '{"code":"smoke-code","name":"smoke1"}')
echo "register: $REG"
HOST_ID=$(echo "$REG" | sed -E 's/.*"host_id":"([^"]+)".*/\1/')
KEY_ID=$(echo "$REG" | sed -E 's/.*"key_id":"([^"]+)".*/\1/')
SECRET=$(echo "$REG" | sed -E 's/.*"secret":"([^"]+)".*/\1/')
./target/debug/glow-collector --addr http://127.0.0.1:18080/report --token "$HOST_ID:$KEY_ID:$SECRET" --interval 1 --config "$DIR/client.toml" &
CPID=$!
# 采集器首包含 DNS 探测，启动可能 >2s：轮询等数据可见（最多 10s）
STATUS=""
for _ in $(seq 1 20); do
  STATUS=$(curl -fsS http://127.0.0.1:18080/api/v1/status || true)
  echo "$STATUS" | grep -q '"online":true' && break
  sleep 0.5
done
echo "status: $STATUS"
echo "$STATUS" | grep -q '"name":"smoke1"' || { echo "SMOKE FAILED: host missing"; exit 1; }
echo "$STATUS" | grep -q '"online":true' || { echo "SMOKE FAILED: no ingest within 10s"; exit 1; }
echo "SMOKE OK"
kill $CPID 2>/dev/null || true
