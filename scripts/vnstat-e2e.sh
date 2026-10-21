#!/bin/sh
# vnStat 模式端到端：
#   1) fake vnstat 输出 JSON → collector --vnstat → server vnstat_monthly → /api/v1/status
#   2) fake vnstat 让 --json 失败并回退文本 `-m` → 验证文本解析与 upsert
set -eu
DIR=$(mktemp -d)
PORT=18102
BASE="http://127.0.0.1:$PORT"
PASS=0
FAIL=0
ok() { echo "PASS  $1"; PASS=$((PASS + 1)); }
bad() { echo "FAIL  $1"; FAIL=$((FAIL + 1)); }
trap 'kill $SPID $CPID 2>/dev/null || true; rm -rf "$DIR"' EXIT

cat > "$DIR/config.toml" <<EOF
http_addr = "127.0.0.1:$PORT"
db_path = "$DIR/stats.db"
registration_codes = ["vcode", "vcode2"]
aggregation.enabled = false
alerts.enabled = false
backup_enabled = false
EOF

# fake vnstat：先 JSON（rx=123456789, tx=987654321）
cat > "$DIR/fake-vnstat" <<'EOF'
#!/bin/sh
if [ "$1" = "--json" ]; then
  cat <<JSON
{"vnstatversion":"2.12","jsonversion":"1","interfaces":[
 {"name":"eth0","traffic":{"months":[
   {"id":"2026-09","date":{"year":2026,"month":9},"rx":1,"tx":2},
   {"id":"2026-10","date":{"year":2026,"month":10},"rx":100000000,"tx":900000000}]}},
 {"name":"eth1","traffic":{"months":[
   {"id":"2026-10","date":{"year":2026,"month":10},"rx":23456789,"tx":87654321}]}}
]}
JSON
  exit 0
fi
exit 1
EOF
chmod +x "$DIR/fake-vnstat"

SSR_MASTER_KEY=mk SSR_ADMIN_PASS=pass SSR_JWT_SECRET=jwt \
  ./target/debug/glow-server --config "$DIR/config.toml" --dev-insecure > "$DIR/server.log" 2>&1 &
SPID=$!
sleep 1

REG=$(curl -fsS -X POST "$BASE/api/v1/register" -H 'content-type: application/json' -d '{"code":"vcode","name":"vhost"}')
H=$(echo "$REG" | sed -E 's/.*"host_id":"([^"]+)".*/\1/')
K=$(echo "$REG" | sed -E 's/.*"key_id":"([^"]+)".*/\1/')
S=$(echo "$REG" | sed -E 's/.*"secret":"([^"]+)".*/\1/')

./target/debug/glow-collector --config "$DIR/client.toml" --addr "$BASE/report" \
  --token "$H:$K:$S" --interval 1 --vnstat --vnstat-cmd "$DIR/fake-vnstat" > "$DIR/collector.log" 2>&1 &
CPID=$!

VN=""
for _ in $(seq 1 20); do
  ST=$(curl -fsS "$BASE/api/v1/status" || true)
  if echo "$ST" | grep -q '"vnstat":{"month":"2026-10"'; then VN="$ST"; break; fi
  sleep 0.5
done
if [ -n "$VN" ]; then
  ok "vnstat JSON reported to /status"
  echo "$VN" | grep -q '"rx_bytes":123456789' && ok "month rx = sum(eth0+eth1)=123456789" || bad "month rx mismatch"
  echo "$VN" | grep -q '"tx_bytes":987654321' && ok "month tx = sum=987654321" || bad "month tx mismatch"
  echo "$VN" | grep -q '"iface":"eth0,eth1"' && ok "iface lists both interfaces" || bad "iface mismatch"
else
  bad "vnstat JSON reported to /status"
fi

# 与服务端自算的“自开机累计/区间差值”解耦：network_in 不应等于 vnstat rx
if [ -n "$VN" ]; then
  NI=$(echo "$VN" | sed -E 's/.*"network_in":([0-9]+).*/\1/')
  [ "$NI" != "123456789" ] && ok "network_in stays system-counter (not vnstat)" || bad "network_in overwritten by vnstat"
fi

# 文本回退：让 --json 失败，只提供 -m 输出（2 GiB / 1 GiB）
kill $CPID 2>/dev/null || true
cat > "$DIR/fake-vnstat" <<'EOF'
#!/bin/sh
if [ "$1" = "--json" ]; then exit 1; fi
cat <<TXT
eth0 / monthly

        month        rx      |     tx      |    total
    ------------------------+-------------+-------------
    2026-10      2.00 GiB   |  1.00 GiB   |  3.00 GiB
TXT
EOF
chmod +x "$DIR/fake-vnstat"
# 使用新的 host（避免 seq 状态冲突）验证文本解析路径
REG2=$(curl -s -X POST "$BASE/api/v1/register" -H 'content-type: application/json' -d '{"code":"vcode2","name":"vhost2"}')
H2=$(echo "$REG2" | sed -E 's/.*"host_id":"([^"]+)".*/\1/')
K2=$(echo "$REG2" | sed -E 's/.*"key_id":"([^"]+)".*/\1/')
S2=$(echo "$REG2" | sed -E 's/.*"secret":"([^"]+)".*/\1/')
./target/debug/glow-collector --config "$DIR/client2.toml" --addr "$BASE/report" \
  --token "$H2:$K2:$S2" --interval 1 --vnstat --vnstat-cmd "$DIR/fake-vnstat" > "$DIR/collector2.log" 2>&1 &
CPID=$!
TXTOK=""
for _ in $(seq 1 24); do
  ST2=$(curl -fsS "$BASE/api/v1/status" || true)
  if echo "$ST2" | grep -q '"rx_bytes":2147483648'; then TXTOK=1; break; fi
  sleep 0.5
done
[ -n "$TXTOK" ] && ok "vnstat text fallback parsed (2 GiB)" || bad "vnstat text fallback"

kill $CPID 2>/dev/null || true
echo "----------------------------------------"
echo "VNSTAT E2E: $PASS passed, $FAIL failed"
[ "$FAIL" = "0" ]
