#!/bin/sh
# 部署发布脚本：按目标平台（linux / freebsd）与组件（server / collector）构建并打包，
# 输出可直接分发的部署包（服务端与客户端分开打包，不混在一起）。
#
# 用法：
#   scripts/deploy-release.sh [--platform linux|freebsd|all] [--component server|collector|client|all]
#                             [--arch x86_64|aarch64] [--out DIR]
#                             [--skip-build] [--skip-web]
#
# 产物（默认 dist/deploy/）：
#   glow-server-<platform>-<arch>-<version>.tar.gz
#   glow-collector-<platform>-<arch>-<version>.tar.gz
#   sha256sums.txt
#
# 每个压缩包内含二进制、平台服务文件（systemd / FreeBSD rc.d）、示例配置、
# 服务端额外含 web/dist 静态资源，以及可选的 install.sh。
set -eu
cd "$(dirname "$0")/.."

PLATFORM="all"
COMPONENT="all"
ARCH="x86_64"
OUT="dist/deploy"
SKIP_BUILD=0
SKIP_WEB=0
WEB_DIST="${WEB_DIST:-web/dist}"

usage() {
  cat <<'EOF'
用法: scripts/deploy-release.sh [选项]

选项:
  -p, --platform <linux|freebsd|all>       目标平台（默认 all）
  -c, --component <server|collector|client|all>
                                           打包组件（默认 all；client 为 collector 别名）
      --arch <x86_64|aarch64>              目标架构（默认 x86_64）
  -o, --out <dir>                          输出目录（默认 dist/deploy）
      --skip-build                         跳过交叉编译，使用 target/<triple>/release 下已有产物
      --skip-web                           跳过 pnpm build，使用已有 web/dist
  -h, --help                               显示帮助

说明:
  - linux 使用 x86_64/aarch64-unknown-linux-musl（zig + cargo-zigbuild 交叉构建）
  - freebsd 使用 x86_64/aarch64-unknown-freebsd
  - 服务端包包含 glow-server、web 静态资源、config.toml、服务文件与 install.sh
  - 客户端包包含 glow-collector、client.toml.example、服务文件与 install.sh
  - 压缩包内顶层目录分别为 glow-server/ 与 glow-collector/；安装脚本不会覆盖已有配置
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    -p|--platform)
      [ $# -ge 2 ] || { echo "error: $1 需要参数" >&2; exit 2; }
      PLATFORM=$2
      shift 2
      ;;
    --platform=*)
      PLATFORM=${1#*=}
      shift
      ;;
    -c|--component)
      [ $# -ge 2 ] || { echo "error: $1 需要参数" >&2; exit 2; }
      COMPONENT=$2
      shift 2
      ;;
    --component=*)
      COMPONENT=${1#*=}
      shift
      ;;
    --arch)
      [ $# -ge 2 ] || { echo "error: $1 需要参数" >&2; exit 2; }
      ARCH=$2
      shift 2
      ;;
    --arch=*)
      ARCH=${1#*=}
      shift
      ;;
    -o|--out)
      [ $# -ge 2 ] || { echo "error: $1 需要参数" >&2; exit 2; }
      OUT=$2
      shift 2
      ;;
    --out=*)
      OUT=${1#*=}
      shift
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    --skip-web)
      SKIP_WEB=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: 未知参数: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

case "$PLATFORM" in
  linux|freebsd) PLATFORMS=$PLATFORM ;;
  all) PLATFORMS="linux freebsd" ;;
  *) echo "error: --platform 只支持 linux|freebsd|all（got: ${PLATFORM}）" >&2; exit 2 ;;
esac

case "$COMPONENT" in
  client|collector) COMPONENTS="collector" ;;
  server) COMPONENTS="server" ;;
  all) COMPONENTS="server collector" ;;
  *) echo "error: --component 只支持 server|collector|client|all（got: ${COMPONENT}）" >&2; exit 2 ;;
esac

triple_for() {
  case "$1:$2" in
    linux:x86_64) echo "x86_64-unknown-linux-musl" ;;
    linux:aarch64) echo "aarch64-unknown-linux-musl" ;;
    freebsd:x86_64) echo "x86_64-unknown-freebsd" ;;
    freebsd:aarch64) echo "aarch64-unknown-freebsd" ;;
    *) return 1 ;;
  esac
}

# 尽早校验平台/架构组合，避免无效参数先触发前端构建
for _p in $PLATFORMS; do
  triple_for "$_p" "$ARCH" >/dev/null || {
    echo "error: 不支持的平台/架构组合: ${_p}/${ARCH}（支持 linux/freebsd + x86_64/aarch64）" >&2
    exit 2
  }
done

contains_word() {
  case " $2 " in
    *" $1 "*) return 0 ;;
    *) return 1 ;;
  esac
}

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  elif command -v openssl >/dev/null 2>&1; then
    openssl dgst -sha256 "$1" | awk '{print $NF}'
  else
    echo "error: 需要 sha256sum / shasum / openssl 之一" >&2
    return 1
  fi
}

# 验证关键输入存在
[ -f web/package.json ] || { echo "error: 缺少 web/package.json" >&2; exit 1; }
[ -f config.toml ] || { echo "error: 缺少 config.toml" >&2; exit 1; }
[ -f LICENSE ] || { echo "error: 缺少 LICENSE" >&2; exit 1; }

# 版本/构建信息（用于 BUILD-INFO.txt 与产物命名）
if git rev-parse --git-dir >/dev/null 2>&1; then
  COMMIT=$(git rev-parse HEAD)
  if [ -n "$(git status --porcelain)" ]; then DIRTY=yes; else DIRTY=no; fi
  VERSION="${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}"
else
  COMMIT=unknown
  DIRTY=unknown
  VERSION="${VERSION:-dev}"
fi
VERSION_SAFE=$(printf '%s' "$VERSION" | tr '/ ' '--')

# 预检工具
if [ "$SKIP_BUILD" -eq 0 ]; then
  command -v zig >/dev/null 2>&1 || { echo "error: 未找到 zig（brew install zig / 包管理器安装）" >&2; exit 1; }
  command -v cargo-zigbuild >/dev/null 2>&1 || { echo "error: 未找到 cargo-zigbuild（cargo install cargo-zigbuild）" >&2; exit 1; }
  command -v rustup >/dev/null 2>&1 || { echo "error: 未找到 rustup（用于检查/安装交叉目标）" >&2; exit 1; }
fi

# 服务端需要 web/dist；默认重新构建前端
if contains_word server "$COMPONENTS"; then
  if [ "$SKIP_WEB" -eq 0 ]; then
    command -v pnpm >/dev/null 2>&1 || { echo "error: 未找到 pnpm（可先构建前端并使用 --skip-web）" >&2; exit 1; }
    echo "==> building web frontend"
    ( cd web && pnpm install --frozen-lockfile && pnpm build )
  fi
  [ -f "$WEB_DIST/index.html" ] || {
    echo "error: 缺少 $WEB_DIST/index.html（先执行 pnpm build 或去掉 --skip-web）" >&2
    exit 1
  }
fi

mkdir -p "$OUT"
OUT_ABS=$(cd "$OUT" && pwd -P)

STAGE=""
cleanup() {
  if [ -n "$STAGE" ] && [ -d "$STAGE" ]; then
    rm -rf "$STAGE"
  fi
}
trap cleanup EXIT HUP INT TERM

for platform in $PLATFORMS; do
  triple=$(triple_for "$platform" "$ARCH") || {
    echo "error: 不支持的平台/架构组合: ${platform}/${ARCH}（支持 linux/freebsd + x86_64/aarch64）" >&2
    exit 2
  }

  # 1) 交叉构建（只构建所选组件）
  if [ "$SKIP_BUILD" -eq 0 ]; then
    rustup target list --installed | grep -qx "$triple" || {
      echo "error: Rust 目标 $triple 未安装（执行: rustup target add $triple）" >&2
      exit 1
    }
    PKGS=""
    for comp in $COMPONENTS; do
      case "$comp" in
        server) PKGS="$PKGS -p glow-server" ;;
        collector) PKGS="$PKGS -p glow-collector" ;;
      esac
    done
    echo "==> building $triple ($COMPONENTS)"
    # PKGS 为 "-p glow-server -p glow-collector" 形式的参数列表，需按空格拆分
    # shellcheck disable=SC2086
    cargo zigbuild --release --target "$triple" $PKGS
  fi

  # 2) 逐组件打包（服务端/客户端分开）
  for comp in $COMPONENTS; do
    case "$comp" in
      server) bin="glow-server" ;;
      collector) bin="glow-collector" ;;
    esac
    src="target/$triple/release/$bin"
    [ -f "$src" ] || {
      echo "error: 缺少构建产物 ${src}（先交叉构建，或去掉 --skip-build）" >&2
      exit 1
    }

    STAGE=$(mktemp -d)
    pkg="$STAGE/$bin"
    mkdir -p "$pkg"

    cp "$src" "$pkg/$bin"
    chmod 755 "$pkg/$bin"
    cp LICENSE "$pkg/LICENSE"

    if [ "$comp" = "server" ]; then
      mkdir -p "$pkg/web"
      cp -R "$WEB_DIST/." "$pkg/web/"
      cp config.toml "$pkg/config.toml"
      cp packaging/install-server.sh "$pkg/install.sh"
      chmod 755 "$pkg/install.sh"
      if [ "$platform" = "linux" ]; then
        mkdir -p "$pkg/systemd"
        cp systemd/glow-server.service "$pkg/systemd/glow-server.service"
      else
        mkdir -p "$pkg/rc.d"
        cp packaging/freebsd/rc.d/glow_server "$pkg/rc.d/glow_server"
        chmod 755 "$pkg/rc.d/glow_server"
      fi
    else
      cp packaging/client.toml.example "$pkg/client.toml.example"
      cp packaging/install-collector.sh "$pkg/install.sh"
      chmod 755 "$pkg/install.sh"
      if [ "$platform" = "linux" ]; then
        mkdir -p "$pkg/systemd"
        cp systemd/glow-collector.service "$pkg/systemd/glow-collector.service"
      else
        mkdir -p "$pkg/rc.d"
        cp packaging/freebsd/rc.d/glow_collector "$pkg/rc.d/glow_collector"
        chmod 755 "$pkg/rc.d/glow_collector"
      fi
    fi

    {
      echo "project: ServerStatus-Glow"
      echo "component: $comp"
      echo "platform: $platform"
      echo "arch: $ARCH"
      echo "target: $triple"
      echo "version: $VERSION"
      echo "commit: $COMMIT"
      echo "dirty: $DIRTY"
      echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
      echo "rustc: $(rustc -V 2>/dev/null || echo n/a)"
      echo "zig: $(zig version 2>/dev/null || echo n/a)"
      echo "cargo-zigbuild: $(cargo-zigbuild --version 2>/dev/null || echo n/a)"
      echo "host: $(uname -srm)"
      if [ "$comp" = "server" ]; then
        echo "web_index_sha256: $(sha256_file "$WEB_DIST/index.html")"
      fi
    } > "$pkg/BUILD-INFO.txt"

    artifact="$OUT_ABS/$bin-$platform-$ARCH-$VERSION_SAFE.tar.gz"
    # 顶层目录保留为 glow-server/ 或 glow-collector/
    ( cd "$STAGE" && tar -czf "$artifact" "$bin" )
    rm -rf "$STAGE"
    STAGE=""
    echo "==> packaged $artifact"
  done
done

# 3) 校验和（覆盖输出目录内所有部署包）
(
  cd "$OUT_ABS"
  : > sha256sums.txt
  found=0
  for f in glow-server-*.tar.gz glow-collector-*.tar.gz; do
    [ -f "$f" ] || continue
    echo "$(sha256_file "$f")  $f" >> sha256sums.txt
    found=1
  done
  [ "$found" -eq 1 ] || : > sha256sums.txt
)

echo
echo "部署包已生成: $OUT_ABS"
ls -lh "$OUT_ABS"/glow-server-*.tar.gz "$OUT_ABS"/glow-collector-*.tar.gz 2>/dev/null || true
echo
echo "校验和:"
cat "$OUT_ABS/sha256sums.txt"
echo
echo "安装示例:"
echo "  tar -xzf <artifact>.tar.gz && cd glow-server   # 或 glow-collector"
echo "  sudo ./install.sh          # 仅安装（不启动，不覆盖已有配置）"
echo "  sudo ./install.sh --enable # 安装并 enable + start 服务"
