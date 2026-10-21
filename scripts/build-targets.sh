#!/bin/sh
# 交叉构建：Linux musl + FreeBSD（不下载镜像/不使用 Docker）
#
# 依赖：
#   rustup target add <triple>        （x86_64-unknown-linux-musl / x86_64-unknown-freebsd）
#   zig + cargo-zigbuild              （brew install zig; cargo install cargo-zigbuild）
#
# 产物：target/<triple>/release/glow-server, glow-collector
# 说明：FreeBSD 版采集器使用 sysctl/getifaddrs/getfsstat 原生实现（不依赖 sysinfo），
#       因此不需要 FreeBSD 系统库（libkvm/libgeom/libdevstat...）。
set -eu
cd "$(dirname "$0")/.."

command -v zig >/dev/null 2>&1 || { echo "error: zig not found (brew install zig)"; exit 1; }
command -v cargo-zigbuild >/dev/null 2>&1 || { echo "error: cargo-zigbuild not found (cargo install cargo-zigbuild)"; exit 1; }

TARGETS="${TARGETS:-x86_64-unknown-linux-musl x86_64-unknown-freebsd}"

for t in $TARGETS; do
  echo "==> building $t"
  rustup target list --installed | grep -qx "$t" || {
    echo "error: rust target $t not installed (rustup target add $t)"
    exit 1
  }
  cargo zigbuild --release --target "$t" -p glow-server -p glow-collector
  ls -lh "target/$t/release/glow-server" "target/$t/release/glow-collector"
  file "target/$t/release/glow-server" "target/$t/release/glow-collector" || true
done

echo
echo "artifacts:"
for t in $TARGETS; do
  printf '  %-32s %s\n' "$t" "$(cd "target/$t/release" && shasum -a 256 glow-server glow-collector | tr '\n' ' ')"
done
