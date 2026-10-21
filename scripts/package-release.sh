#!/bin/sh
# 打包 release 资源（Linux musl + FreeBSD）：
#   dist/release/
#     glow-server-<triple> / glow-collector-<triple>   （可直接分发）
#     glow-<triple>.tar.gz                            （含两个二进制 + LICENSE + BUILD-INFO.txt）
#     BUILD-INFO.txt
#     sha256sums.txt
set -eu
cd "$(dirname "$0")/.."

OUT="${OUT:-dist/release}"
TRIPLES="${TARGETS:-x86_64-unknown-linux-musl x86_64-unknown-freebsd}"

rm -rf "$OUT"
mkdir -p "$OUT"
OUT_ABS=$(cd "$OUT" && pwd -P)

{
  echo "project: ServerStatus-Glow"
  echo "commit: $(git rev-parse HEAD)"
  echo "dirty: $(if [ -n "$(git status --porcelain)" ]; then echo yes; else echo no; fi)"
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "rustc: $(rustc -V)"
  echo "zig: $(zig version 2>/dev/null || echo n/a)"
  echo "cargo-zigbuild: $(cargo-zigbuild --version 2>/dev/null || echo n/a)"
  echo "host: $(uname -srm)"
} > "$OUT/BUILD-INFO.txt"

for t in $TRIPLES; do
  for bin in glow-server glow-collector; do
    src="target/$t/release/$bin"
    [ -f "$src" ] || { echo "error: missing $src (run scripts/build-targets.sh first)"; exit 1; }
    cp "$src" "$OUT/$bin-$t"
    chmod 755 "$OUT/$bin-$t"
  done

  stage=$(mktemp -d)
  cp "$OUT/glow-server-$t" "$stage/glow-server"
  cp "$OUT/glow-collector-$t" "$stage/glow-collector"
  cp LICENSE "$stage/LICENSE"
  cp "$OUT/BUILD-INFO.txt" "$stage/BUILD-INFO.txt"
  ( cd "$stage" && tar -czf "$OUT_ABS/glow-$t.tar.gz" glow-server glow-collector LICENSE BUILD-INFO.txt )
  rm -rf "$stage"
done

( cd "$OUT" && shasum -a 256 glow-server-* glow-collector-* ./*.tar.gz > sha256sums.txt )

echo "release assets in $OUT:"
ls -lh "$OUT"
echo
cat "$OUT/BUILD-INFO.txt"
echo
cat "$OUT/sha256sums.txt"
