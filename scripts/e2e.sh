#!/bin/sh
# 端到端测试（M0-M2）：启动 → healthz/openapi → 注册 → 采集上报 → 数据可见 →
# history/export → admin JWT → internal 守卫 → 错误路径 → SPA
set -eu
DIR=$(mktemp -d)
PORT=18100
BASE="http://127.0.0.1:$PORT"
PASS=0; FAIL=0
ok()   { echo "PASS  $1"; PASS=$((PASS+1)); }
bad()  { echo "FAIL  $1"; FAIL=$((FAIL+1)); }
trap 'kill $SPID $CPID 2>/dev/null || true; rm -rf "$DIR"' EXIT

cat > "$DIR/config.toml" <<EOF
http_addr = "127.0.0.1:$PORT"
db_path = "$DIR/stats.db"
registration_codes = ["e2e-code"]
internal_token = "it-token"
# 告警引擎：e2e 需要快速观察，1s 一次
alerts.tick_secs = 1

[alerts.channels.log]
type = "log"
EOF

SSR_MASTER_KEY=e2e-master SSR_ADMIN_PASS=testpass SSR_JWT_SECRET=testjwt \
  ./target/debug/glow-server --config "$DIR/config.toml" --dev-insecure > "$DIR/server.log" 2>&1 &
SPID=$!
sleep 1

# 1) healthz
curl -fsS "$BASE/healthz" | grep -q '"ok":true' && ok "healthz" || bad "healthz"

# 2) openapi.json
curl -fsS "$BASE/openapi.json" | grep -q '"/api/v1/status"' && ok "openapi.json" || bad "openapi.json"

# 3) 注册
REG=$(curl -fsS -X POST "$BASE/api/v1/register" -H 'content-type: application/json' -d '{"code":"e2e-code","name":"e2e-host"}')
HOST=$(echo "$REG" | sed -E 's/.*"host_id":"([^"]+)".*/\1/')
KEY=$(echo "$REG" | sed -E 's/.*"key_id":"([^"]+)".*/\1/')
SEC=$(echo "$REG" | sed -E 's/.*"secret":"([^"]+)".*/\1/')
[ -n "$HOST" ] && [ -n "$KEY" ] && [ -n "$SEC" ] && ok "register ($HOST/$KEY)" || bad "register"

# 3b) 一次性注册码：重启前也禁止复用（v2 落库；此处验证同进程重复使用 401）
CODE2=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/register" -H 'content-type: application/json' -d '{"code":"e2e-code"}')
[ "$CODE2" = "401" ] && ok "registration code single-use (401)" || bad "registration code single-use (got $CODE2)"

# 4) 采集上报 5s
./target/debug/glow-collector --addr "$BASE/report" --token "$HOST:$KEY:$SEC" --interval 1 --config "$DIR/client.toml" > "$DIR/collector.log" 2>&1 &
CPID=$!

# 5) 等待数据可见（cpu 非空 & online），最多 15s
SEEN=""
for i in $(seq 1 30); do
  STATUS=$(curl -fsS "$BASE/api/v1/status" || true)
  if echo "$STATUS" | grep -qE '"cpu":[0-9]' && echo "$STATUS" | grep -q '"online":true'; then
    SEEN="$STATUS"; break
  fi
  sleep 0.5
done
if [ -n "$SEEN" ]; then ok "status shows live data (cpu+online)"; else bad "status shows live data"; fi

# 6) history（raw 点）
H=$(curl -fsS "$BASE/api/v1/history?host=$HOST&start=$(($(date +%s)-120))&end=$(date +%s)&limit=50")
echo "$H" | grep -q '"points"' && echo "$H" | grep -qE '"ts":[0-9]' && ok "history raw points" || bad "history raw points"

# 7) export csv
C=$(curl -fsS "$BASE/api/v1/export?host=$HOST&start=$(($(date +%s)-120))&end=$(date +%s)")
echo "$C" | grep -q '^host,ts,cpu_avg' && ok "export csv header" || bad "export csv header"

# 8) admin auth + JWT 守卫
T=$(curl -fsS -X POST "$BASE/api/v1/admin/auth" -H 'content-type: application/json' -d '{"username":"admin","password":"testpass"}' | sed -E 's/.*"token":"([^"]+)".*/\1/')
[ -n "$T" ] && curl -fsS "$BASE/api/v1/admin/hosts" -H "Authorization: Bearer $T" | grep -q "$HOST" && ok "admin jwt -> hosts" || bad "admin jwt -> hosts"
CODE=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/v1/admin/hosts")
[ "$CODE" = "401" ] && ok "admin guard 401 without token" || bad "admin guard 401 (got $CODE)"

# 8b) alerts/incidents 空列表契约（M2 修复：默认查询必须 200 + JSON 数组）
A=$(curl -fsS "$BASE/api/v1/alerts")
echo "$A" | grep -q '^\[' && ok "alerts default 200 + array" || bad "alerts default ($A)"
I=$(curl -fsS "$BASE/api/v1/incidents")
echo "$I" | grep -q '^\[' && ok "incidents default 200 + array" || bad "incidents default ($I)"

# 9) internal 守卫
CODE=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/internal/status")
[ "$CODE" = "401" ] && ok "internal guard 401 without token" || bad "internal guard 401 (got $CODE)"
curl -fsS "$BASE/internal/status" -H 'x-service-token: it-token' | grep -q '"servers"' && ok "internal with token" || bad "internal with token"

# 10) 错误路径：缺头 / 坏体 / 415
CODE=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/report" -H 'content-type: application/x-protobuf' --data-binary 'garbage')
[ "$CODE" = "400" ] && ok "report garbage body -> 400" || bad "report garbage -> 400 (got $CODE)"
CODE=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/report" -H 'content-type: text/plain' --data-binary 'x')
[ "$CODE" = "415" ] && ok "report wrong content-type -> 415" || bad "report 415 (got $CODE)"
CODE=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/report" -H 'content-type: application/x-protobuf' --data-binary 'garbage' -H "x-host-id: $HOST" -H "x-key-id: $KEY" -H 'x-timestamp: 1' -H 'x-seq: 9' -H 'x-signature: aa')
[ "$CODE" = "400" ] && ok "report malformed -> 400" || bad "report malformed 400 (got $CODE)"

# 11) M3：规则 CRUD + dry-run + 触发链路（alerts/incidents）
RID=$(curl -fsS -X POST "$BASE/api/v1/admin/rules" -H "Authorization: Bearer $T" -H 'content-type: application/json' \
  -d '{"name":"online-up","metric":"online","op":">=","threshold":1,"duration_secs":0,"severity":"warning","channels":["log"]}' \
  | sed -E 's/.*"id":([0-9]+).*/\1/')
[ -n "$RID" ] && ok "create alert rule (id=$RID)" || bad "create alert rule"

curl -fsS -X POST "$BASE/api/v1/admin/rules/$RID/dry-run" -H "Authorization: Bearer $T" | grep -q '"hosts"' \
  && ok "rule dry-run" || bad "rule dry-run"

FIRED=""
for _ in $(seq 1 20); do
  A=$(curl -fsS "$BASE/api/v1/alerts" || true)
  echo "$A" | grep -q 'online-up' && { FIRED=1; break; }
  sleep 0.5
done
[ -n "$FIRED" ] && ok "rule fires -> /alerts" || bad "rule fires -> /alerts"

# M3 通知闭环：outbox 消费 → log 渠道交付（/metrics 计数）
DELIVERED=""
for _ in $(seq 1 30); do
  M=$(curl -fsS "$BASE/metrics" || true)
  N=$(echo "$M" | awk '/^glow_outbox_delivered_total /{print $2}')
  [ "${N:-0}" -ge 1 ] && { DELIVERED=1; break; }
  sleep 0.5
done
[ -n "$DELIVERED" ] && ok "outbox delivered via log channel" || bad "outbox delivery"

curl -fsS "$BASE/api/v1/incidents" | grep -q '"kind":"Alert"' \
  && ok "alert incident created" || bad "alert incident created"

curl -fsS "$BASE/api/v1/uptime?host=$HOST&range=day" | grep -q '"mttr_secs"' \
  && ok "uptime includes mttr/mtbf" || bad "uptime includes mttr/mtbf"

CODE=$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "$BASE/api/v1/admin/rules/$RID" -H "Authorization: Bearer $T")
[ "$CODE" = "204" ] && ok "delete alert rule" || bad "delete alert rule (got $CODE)"

# 12) M4：用户/API key/审计
NUID=$(curl -fsS -X POST "$BASE/api/v1/admin/users" -H "Authorization: Bearer $T" -H 'content-type: application/json' \
  -d '{"username":"viewer1","password":"pass1234","role":"viewer"}' | sed -E 's/.*"id":([0-9]+).*/\1/')
[ -n "$NUID" ] && ok "create viewer user (id=$NUID)" || bad "create viewer user"

VT=$(curl -fsS -X POST "$BASE/api/v1/admin/auth" -H 'content-type: application/json' \
  -d '{"username":"viewer1","password":"pass1234"}' | sed -E 's/.*"token":"([^"]+)".*/\1/')
[ -n "$VT" ] && curl -fsS "$BASE/api/v1/admin/hosts" -H "Authorization: Bearer $VT" | grep -q '\[' \
  && ok "viewer jwt login + read" || bad "viewer jwt login + read"
CODE=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/admin/rules" -H "Authorization: Bearer $VT" \
  -H 'content-type: application/json' -d '{"name":"nope","metric":"cpu","op":">=","threshold":1}')
[ "$CODE" = "403" ] && ok "viewer cannot write (403)" || bad "viewer write (got $CODE)"

KEY=$(curl -fsS -X POST "$BASE/api/v1/admin/users/$NUID/api-key" -H "Authorization: Bearer $T" | sed -E 's/.*"api_key":"([^"]+)".*/\1/')
[ -n "$KEY" ] && curl -fsS "$BASE/api/v1/admin/hosts" -H "x-api-key: $KEY" | grep -q '\[' \
  && ok "api key auth (viewer)" || bad "api key auth"

curl -fsS "$BASE/api/v1/admin/audit" -H "Authorization: Bearer $T" | grep -q 'user.create' \
  && ok "audit log records admin writes" || bad "audit log"

# 13) M4：主机元数据 CRUD（DB 事实源）
HID=$(curl -fsS -X POST "$BASE/api/v1/admin/hosts" -H "Authorization: Bearer $T" -H 'content-type: application/json' \
  -d '{"name":"managed1","alias":"m1","meta_json":{"labels":{"os":"debian"}}}' \
  | sed -E 's/.*"id":([0-9]+).*/\1/')
[ -n "$HID" ] && ok "create host (id=$HID)" || bad "create host"
CODE=$(curl -s -o /dev/null -w '%{http_code}' -X PATCH "$BASE/api/v1/admin/hosts/$HID" -H "Authorization: Bearer $T" \
  -H 'content-type: application/json' -d '{"alias":"m1-renamed"}')
[ "$CODE" = "200" ] && ok "patch host" || bad "patch host (got $CODE)"
curl -fsS "$BASE/api/v1/hosts" | grep -q 'managed1' && ok "host visible in /hosts" || bad "host visible"
CODE=$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "$BASE/api/v1/admin/hosts/$HID" -H "Authorization: Bearer $T")
[ "$CODE" = "204" ] && ok "delete host" || bad "delete host (got $CODE)"

# 14) M4：外部探测（tcp）
curl -fsS -X POST "$BASE/api/v1/admin/probes" -H "Authorization: Bearer $T" -H 'content-type: application/json' \
  -d "{\"id\":\"e2e-tcp\",\"kind\":\"tcp\",\"target\":\"127.0.0.1:$PORT\",\"interval_secs\":5,\"timeout_ms\":1000}" \
  | grep -q 'e2e-tcp' && ok "create tcp probe" || bad "create tcp probe"
PROBED=""
for _ in $(seq 1 20); do
  P=$(curl -fsS "$BASE/api/v1/probes" || true)
  echo "$P" | grep -q '"id":"e2e-tcp".*"ok":true' && { PROBED=1; break; }
  sleep 0.5
done
[ -n "$PROBED" ] && ok "probe result ok" || bad "probe result ok"
CODE=$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "$BASE/api/v1/admin/probes/e2e-tcp" -H "Authorization: Bearer $T")
[ "$CODE" = "204" ] && ok "delete probe" || bad "delete probe (got $CODE)"

# 15) M5：metrics + export 扩展
curl -fsS "$BASE/metrics" | grep -q 'glow_ingest_total' && ok "metrics exposed" || bad "metrics exposed"
curl -fsS "$BASE/metrics" | grep -q 'glow_write_duration_seconds_bucket' && ok "metrics write histogram" || bad "metrics write histogram"
curl -fsS "$BASE/metrics" | grep -q 'glow_outbox_pending' && ok "metrics outbox backlog" || bad "metrics outbox backlog"
curl -fsS "$BASE/api/v1/export?kind=disks&host=$HOST&start=$(( $(date +%s) - 120 ))&end=$(( $(date +%s) + 5 ))" \
  | grep -q '^host,ts,mount' && ok "export kind=disks" || bad "export kind=disks"
CODE=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/v1/export?kind=history&host=$HOST&start=$(( $(date +%s) - 120 ))&end=$(( $(date +%s) + 5 ))&format=xml")
[ "$CODE" = "400" ] && ok "export unsupported format 400" || bad "export unsupported format 400 (got $CODE)"

# 15b) 管理：已配置通知渠道只读列表
curl -fsS "$BASE/api/v1/admin/channels" -H "Authorization: Bearer $T" | grep -q '"name":"log".*"kind":"log"' \
  && ok "admin channels list" || bad "admin channels list"

# 16) SPA
CODE=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/")
[ "$CODE" = "200" ] && ok "spa root 200" || bad "spa root (got $CODE)"

kill $CPID 2>/dev/null || true
echo "----------------------------------------"
echo "E2E: $PASS passed, $FAIL failed"
[ "$FAIL" = "0" ]
