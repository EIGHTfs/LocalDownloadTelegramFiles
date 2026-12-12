#!/usr/bin/env bash
# 下载 Debian bookworm 的最小 C 工具链到 tool/debs/，供 Rust 编译链接使用。
# 需求：本机无 cc/gcc，Rust 编译需要 C linker；不污染系统，只在项目内准备用户态工具链。
# 思路：从 bookworm 的 Packages 索引动态解析每个包 bookworm 里真实的 Filename/Version，
#       不硬编码版本号（版本会因安全更新变动）；下载 .deb 后由 setup-sysroot.sh 解包。
set -euo pipefail

MIRROR="${DEB_MIRROR:-https://mirrors.tuna.tsinghua.edu.cn/debian}"
DIST="$MIRROR/dists/bookworm/main/binary-amd64"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="$SCRIPT_DIR/../debs"
IDX="/tmp/bookworm-pkgs.gz"
mkdir -p "$OUT"

if [ ! -s "$IDX" ]; then
  echo "下载 Packages 索引..."
  curl -fsSL --connect-timeout 10 --max-time 300 "$DIST/Packages.gz" -o "$IDX"
fi

# 需要的根包；完整依赖由 setup-sysroot 阶段用 dpkg-deb -I 递归解析补齐。
PACKAGES=(
  gcc-12
  binutils
  libc6-dev
  linux-libc-dev
  libstdc++-12-dev
)

# 从 Packages 索引里取指定包的 Filename（取索引中最后一个同名包 = 最新版）。
resolve_filename() {
  gzip -dc "$IDX" | awk -v want="$1" '
    BEGIN { RS=""; FS="\n" }
    {
      pkg=""; fn="";
      for (i=1;i<=NF;i++) {
        if ($i ~ /^Package: /) pkg=substr($i,10);
        if ($i ~ /^Filename: /) fn=substr($i,11);
      }
      if (pkg==want && fn!="") found=fn;
    }
    END { if (found!="") print found }
  '
}

for pkg in "${PACKAGES[@]}"; do
  rel="$(resolve_filename "$pkg")"
  if [ -z "$rel" ]; then
    echo "索引中找不到包: $pkg" >&2
    continue
  fi
  name="$(basename "$rel")"
  if [ -s "$OUT/$name" ]; then
    echo "已存在: $name"
    continue
  fi
  echo "下载: $pkg -> $name"
  curl -fsSL --connect-timeout 10 --max-time 300 "$MIRROR/$rel" -o "$OUT/$name" || {
    echo "下载失败: $name" >&2
    rm -f "$OUT/$name"
  }
done
echo "完成，缓存目录: $OUT"
