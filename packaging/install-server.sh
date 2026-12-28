#!/bin/sh
# 安装/升级 ServerStatus-Glow 服务端（Linux systemd / FreeBSD rc.d）
# 用法: sudo ./install.sh [--enable]
# 默认仅安装文件与服务单元（不启动、不覆盖已有配置）；--enable 额外启用并启动服务。
set -eu

ENABLE=0
while [ $# -gt 0 ]; do
  case "$1" in
    --enable) ENABLE=1; shift ;;
    -h|--help)
      cat <<'EOF'
用法: sudo ./install.sh [--enable]
  --enable   安装后启用并启动服务（Linux: systemctl enable --now；FreeBSD: sysrc + service start）
默认仅安装文件与服务单元，不自动启用/启动，不覆盖已有 config.toml 与 .env。
EOF
      exit 0
      ;;
    *) echo "error: 未知参数: $1" >&2; exit 2 ;;
  esac
done

[ "$(id -u)" -eq 0 ] || { echo "error: 需要 root 权限（sudo ./install.sh）" >&2; exit 1; }
DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
OS=$(uname -s)

DATA_DIR="/opt/ServerStatus"
WEB_DIR="/usr/share/glow/web"
BIN="/usr/local/bin/glow-server"

[ -f "$DIR/glow-server" ] || { echo "error: 缺少 $DIR/glow-server" >&2; exit 1; }
[ -f "$DIR/config.toml" ] || { echo "error: 缺少 $DIR/config.toml" >&2; exit 1; }
[ -f "$DIR/web/index.html" ] || { echo "error: 缺少 $DIR/web/index.html（服务端部署包需包含前端资源）" >&2; exit 1; }

case "$OS" in
  Linux)
    [ -f "$DIR/systemd/glow-server.service" ] || {
      echo "error: 部署包缺少 systemd/glow-server.service（可能下载了错误平台的包）" >&2
      exit 1
    }
    ;;
  FreeBSD)
    [ -f "$DIR/rc.d/glow_server" ] || {
      echo "error: 部署包缺少 rc.d/glow_server（可能下载了错误平台的包）" >&2
      exit 1
    }
    ;;
  *)
    echo "error: 不支持的平台 ${OS}（部署包支持 Linux / FreeBSD）" >&2
    exit 1
    ;;
esac

mkdir -p "$DATA_DIR" "$DATA_DIR/certs" "$WEB_DIR" /usr/local/bin

# 二进制
install -m 755 "$DIR/glow-server" "$BIN"

# 前端静态资源（服务端仅从 /usr/share/glow/web 等固定路径发现）
cp -R "$DIR/web/." "$WEB_DIR/"
chmod -R a+rX "$WEB_DIR"

# 配置：仅首次安装写入；将相对路径改为绝对路径，避免 FreeBSD daemon 的工作目录差异
if [ ! -f "$DATA_DIR/config.toml" ]; then
  tmp="$DATA_DIR/.config.toml.tmp.$$"
  sed \
    -e "s|^db_path = \"stats.db\"|db_path = \"$DATA_DIR/stats.db\"|" \
    -e "s|^tls_cert = \"certs/server.pem\"|tls_cert = \"$DATA_DIR/certs/server.pem\"|" \
    -e "s|^tls_key = \"certs/server.key\"|tls_key = \"$DATA_DIR/certs/server.key\"|" \
    -e "s|^tls_client_ca = \"certs/ca.pem\"|tls_client_ca = \"$DATA_DIR/certs/ca.pem\"|" \
    "$DIR/config.toml" > "$tmp"
  chmod 600 "$tmp"
  mv "$tmp" "$DATA_DIR/config.toml"
  echo "已写入配置: $DATA_DIR/config.toml"
else
  echo "保留已有配置: $DATA_DIR/config.toml"
fi

# 环境变量文件（密钥/口令）：仅首次创建，不覆盖
if [ ! -f "$DATA_DIR/.env" ]; then
  umask 077
  cat > "$DATA_DIR/.env" <<'EOF'
# ServerStatus-Glow 服务端环境变量（chmod 600，按需填写）
# SSR_MASTER_KEY=replace-with-random-secret
# SSR_ADMIN_PASS=change-me
# SSR_JWT_SECRET=replace-with-random-secret
# SSR_INTERNAL_TOKEN=optional-service-token
EOF
  umask 022
  chmod 600 "$DATA_DIR/.env"
  echo "已创建环境变量模板: $DATA_DIR/.env（启动前请填写密钥/口令）"
else
  echo "保留已有环境变量: $DATA_DIR/.env"
fi

if [ "$OS" = "Linux" ]; then
  if ! grep -q '^glow:' /etc/group 2>/dev/null; then
    groupadd --system glow
  fi
  if ! id -u glow >/dev/null 2>&1; then
    command -v useradd >/dev/null 2>&1 || { echo "error: 未找到 useradd，无法创建 glow 用户" >&2; exit 1; }
    useradd --system --gid glow --home-dir "$DATA_DIR" --shell /usr/sbin/nologin glow
  fi
  chown -R glow:glow "$DATA_DIR"

  install -m 644 "$DIR/systemd/glow-server.service" /etc/systemd/system/glow-server.service
  echo "已安装 systemd 单元: /etc/systemd/system/glow-server.service"
  if command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload || true
  fi
  if [ "$ENABLE" -eq 1 ]; then
    command -v systemctl >/dev/null 2>&1 || { echo "error: 未找到 systemctl，无法启用服务" >&2; exit 1; }
    systemctl enable --now glow-server
    echo "服务已启用并启动: systemctl status glow-server"
  else
    echo "下一步:"
    echo "  1) 编辑 $DATA_DIR/.env（SSR_MASTER_KEY / SSR_ADMIN_PASS / SSR_JWT_SECRET）"
    echo "  2) 启用并启动: systemctl enable --now glow-server"
  fi
else
  # FreeBSD
  if ! pw groupshow glow >/dev/null 2>&1; then
    pw groupadd glow
  fi
  if ! pw usershow glow >/dev/null 2>&1; then
    pw useradd glow -g glow -d "$DATA_DIR" -s /usr/sbin/nologin -c "ServerStatus-Glow"
  fi
  chown -R glow:glow "$DATA_DIR"

  install -m 755 "$DIR/rc.d/glow_server" /usr/local/etc/rc.d/glow_server
  echo "已安装 rc.d 脚本: /usr/local/etc/rc.d/glow_server"
  if [ "$ENABLE" -eq 1 ]; then
    if command -v sysrc >/dev/null 2>&1; then
      sysrc glow_server_enable=YES
    elif ! grep -q '^glow_server_enable=' /etc/rc.conf.local 2>/dev/null; then
      echo 'glow_server_enable="YES"' >> /etc/rc.conf.local
    fi
    service glow_server start
    echo "服务已启用并启动: service glow_server status"
  else
    echo "下一步:"
    echo "  1) 编辑 $DATA_DIR/.env（SSR_MASTER_KEY / SSR_ADMIN_PASS / SSR_JWT_SECRET）"
    echo "  2) 启用并启动: sysrc glow_server_enable=YES && service glow_server start"
  fi
fi

echo
echo "服务端安装完成。"
echo "  配置: $DATA_DIR/config.toml"
echo "  数据目录: $DATA_DIR"
echo "  静态资源: $WEB_DIR"
echo "  二进制: $BIN"
echo "  注意: 首次配置完成后如需注册主机，请使用一次性注册码 POST /api/v1/register。"
