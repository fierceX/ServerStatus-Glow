#!/bin/sh
# 安装/升级 ServerStatus-Glow 客户端（collector；Linux systemd / FreeBSD rc.d）
# 用法: sudo ./install.sh [--enable]
# 默认仅安装文件与服务单元（不启动、不覆盖已有 client.toml）；--enable 额外启用并启动服务。
set -eu

ENABLE=0
while [ $# -gt 0 ]; do
  case "$1" in
    --enable) ENABLE=1; shift ;;
    -h|--help)
      cat <<'EOF'
用法: sudo ./install.sh [--enable]
  --enable   安装后启用并启动服务（Linux: systemctl enable --now；FreeBSD: sysrc + service start）
默认仅安装文件与服务单元，不自动启用/启动，不覆盖已有 client.toml。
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
BIN="/usr/local/bin/glow-collector"

[ -f "$DIR/glow-collector" ] || { echo "error: 缺少 $DIR/glow-collector" >&2; exit 1; }
[ -f "$DIR/client.toml.example" ] || { echo "error: 缺少 $DIR/client.toml.example" >&2; exit 1; }

case "$OS" in
  Linux)
    [ -f "$DIR/systemd/glow-collector.service" ] || {
      echo "error: 部署包缺少 systemd/glow-collector.service（可能下载了错误平台的包）" >&2
      exit 1
    }
    ;;
  FreeBSD)
    [ -f "$DIR/rc.d/glow_collector" ] || {
      echo "error: 部署包缺少 rc.d/glow_collector（可能下载了错误平台的包）" >&2
      exit 1
    }
    ;;
  *)
    echo "error: 不支持的平台 ${OS}（部署包支持 Linux / FreeBSD）" >&2
    exit 1
    ;;
esac

mkdir -p "$DATA_DIR" /usr/local/bin
install -m 755 "$DIR/glow-collector" "$BIN"

if [ ! -f "$DATA_DIR/client.toml" ]; then
  install -m 600 "$DIR/client.toml.example" "$DATA_DIR/client.toml"
  echo "已写入客户端配置模板: $DATA_DIR/client.toml"
else
  echo "保留已有客户端配置: $DATA_DIR/client.toml"
fi

if [ "$OS" = "Linux" ]; then
  install -m 644 "$DIR/systemd/glow-collector.service" /etc/systemd/system/glow-collector.service
  echo "已安装 systemd 单元: /etc/systemd/system/glow-collector.service"
  if command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload || true
  fi
  if [ "$ENABLE" -eq 1 ]; then
    command -v systemctl >/dev/null 2>&1 || { echo "error: 未找到 systemctl，无法启用服务" >&2; exit 1; }
    systemctl enable --now glow-collector
    echo "服务已启用并启动: systemctl status glow-collector"
  else
    echo "下一步:"
    echo "  1) 编辑 $DATA_DIR/client.toml（addr / host_id / key_id / secret）"
    echo "     或首次注册: glow-collector --config $DATA_DIR/client.toml --register-code <CODE> --addr http://<server>:8080/report"
    echo "  2) 启用并启动: systemctl enable --now glow-collector"
  fi
else
  install -m 755 "$DIR/rc.d/glow_collector" /usr/local/etc/rc.d/glow_collector
  echo "已安装 rc.d 脚本: /usr/local/etc/rc.d/glow_collector"
  if [ "$ENABLE" -eq 1 ]; then
    if command -v sysrc >/dev/null 2>&1; then
      sysrc glow_collector_enable=YES
    elif ! grep -q '^glow_collector_enable=' /etc/rc.conf.local 2>/dev/null; then
      echo 'glow_collector_enable="YES"' >> /etc/rc.conf.local
    fi
    service glow_collector start
    echo "服务已启用并启动: service glow_collector status"
  else
    echo "下一步:"
    echo "  1) 编辑 $DATA_DIR/client.toml（addr / host_id / key_id / secret）"
    echo "     或首次注册: glow-collector --config $DATA_DIR/client.toml --register-code <CODE> --addr http://<server>:8080/report"
    echo "  2) 启用并启动: sysrc glow_collector_enable=YES && service glow_collector start"
  fi
fi

echo
echo "客户端安装完成。"
echo "  配置: $DATA_DIR/client.toml"
echo "  二进制: $BIN"
echo "  可选参数: vnstat / net_quality（默认均关闭）"
