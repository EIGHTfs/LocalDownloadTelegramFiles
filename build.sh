#!/usr/bin/env bash
# 构建本项目的统一入口：自探测工具链 + 可选读 build.env 覆盖，再调 cargo。
# 需求：别人克隆后应零配置构建（有系统 cargo/cc 即可）；无系统 cc 的机器可用项目
#       自带的 sysroot 用户态工具链。所有可变路径来自配置或探测，不在脚本里写死机器专属路径。
# 思路：① source build.env（可选）→ ② 自探测 cargo → ③ 决定 C 工具链（项目 sysroot 优先、系统 cc 兜底）
#       → ④ 打印选用路径 → ⑤ cargo build。探测失败给明确报错，不静默降级。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ① 读取项目构建配置（可选）。全部留空即零配置，走自探测。
# 需求：机器专属路径不写死在脚本，使用者可在本机 build.env 覆盖。
# 思路：build.env 被 gitignore，模板是 build.env.example；source 不存在的文件用 -f 判断避免报错。
BUILD_ENV="${BUILD_ENV:-$ROOT/build.env}"
if [ -f "$BUILD_ENV" ]; then
  # shellcheck disable=SC1090
  source "$BUILD_ENV"
  echo "[build] 已加载构建配置: $BUILD_ENV"
fi
# rustup/cargo 的家目录若由配置指定，必须导出给子进程（cargo shim 靠它找 toolchain）。
# 需求：跨环境迁移后工具链不在默认 HOME 时，构建仍能定位到它。
[ -n "${RUSTUP_HOME:-}" ] && export RUSTUP_HOME
[ -n "${CARGO_HOME:-}" ] && export CARGO_HOME
# crates 镜像索引（可选）：configured 后 cargo 拉依赖走镜像。
[ -n "${CARGO_REGISTRIES_CRATES_IO_INDEX:-}" ] && export CARGO_REGISTRIES_CRATES_IO_INDEX

# ② 自探测 cargo：环境变量覆盖 → PATH → 常见绝对路径，逐一校验可执行。
# 需求：不同机器 cargo 位置不同，写死 $HOME/.cargo/bin 别人必失败。
# 思路：命中即打日志；全找不到则显式报错给修复办法，不静默退化。
resolve_cargo() {
  if [ -n "${CARGO_BIN:-}" ] && [ -x "$CARGO_BIN" ]; then echo "$CARGO_BIN"; return; fi
  if command -v cargo >/dev/null 2>&1; then command -v cargo; return; fi
  for candidate in "$HOME/.cargo/bin/cargo" /usr/local/cargo/bin/cargo /usr/bin/cargo; do
    if [ -x "$candidate" ]; then echo "$candidate"; return; fi
  done
  return 1
}
if ! CARGO="$(resolve_cargo)"; then
  echo "✗ 找不到可执行 cargo：请安装 Rust，或在 build.env 里设置 CARGO_BIN=<绝对路径>" >&2
  exit 127
fi
echo "[build] cargo: $CARGO"

# ③ 决定 C 工具链。项目私有 sysroot 存在就修链接脚本并用其 cc 包装；否则用系统 cc。
# 需求：本机（无系统 cc）靠项目 sysroot；别人有系统 cc 时不该依赖 gitignore 的 sysroot。
# 思路：SYSROOT_DIR 可覆盖，默认 <项目根>/sysroot；判断 sysroot 里是否真有 gcc，有才用它。
SYSROOT="${SYSROOT_DIR:-$ROOT/sysroot}"
SYSROOT_GCC="$SYSROOT/usr/bin/x86_64-linux-gnu-gcc-12"
if [ -x "$SYSROOT_GCC" ]; then
  # 私有工具链：链接脚本里的绝对路径可能在仓库改名后失效，先自动修正再编译。
  # 需求：改名/移动项目后编译不失败，且无需手动重跑修正脚本。
  LIBM="$SYSROOT/usr/lib/x86_64-linux-gnu/libm.so"
  if [ -f "$LIBM" ] && ! grep -qF "$ROOT" "$LIBM"; then
    echo "[build] 检测到 sysroot 链接脚本路径过期，自动修正..."
    python3 "$ROOT/tool/fix-sysroot-libc.py"
  fi
  export CC="${CC:-$ROOT/tool/bin/cc}"
  export AR="${AR:-$SYSROOT/usr/bin/x86_64-linux-gnu-ar}"
  # 部分 crate 直接 exec "cc" 而不读 CC 变量，需把包装脚本目录与 sysroot/bin 放进 PATH。
  # 需求：本机无系统 cc，链接器必须从 PATH 可见，否则 cargo 报 linker cc not found。
  export PATH="$ROOT/tool/bin:$SYSROOT/usr/bin:$PATH"
  export LD_LIBRARY_PATH="$SYSROOT/usr/lib/x86_64-linux-gnu:$SYSROOT/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  echo "[build] C 工具链: 项目 sysroot ($SYSROOT)"
else
  # 系统工具链：走 PATH/环境里的 cc、ar，不碰项目 sysroot，也不加私有 LD_LIBRARY_PATH。
  # 需求：别人克隆后无 sysroot 也能构建；cc 由 cargo/cc-rs 自己探测即可。
  # 思路：提前探测一次 cc，找不到就明确报错（带修复提示），不把 cc-rs 的底层报错当正常失败。
  if [ -z "${CC:-}" ]; then
    if command -v cc >/dev/null 2>&1; then
      CC="$(command -v cc)"; export CC
    elif command -v gcc >/dev/null 2>&1; then
      CC="$(command -v gcc)"; export CC
    else
      echo "✗ 找不到系统 C 编译器(cc/gcc)：请安装构建工具链，或在 build.env 里设置 CC / SYSROOT_DIR" >&2
      exit 127
    fi
  fi
  echo "[build] C 工具链: $CC（系统/配置）"
fi

# ④ 在项目根执行：默认构建 release；第一个参数为 test 时跑单元测试（工具链探测完全复用）。
# 需求：测试与构建共用同一套自探测，避免各记一长串环境变量；别人有系统工具链时直接 cargo test。
# 思路：子命令只识别第一个参数，其余参数透传给 cargo；exec 保留退出码。
cd "$ROOT"
if [ "${1:-}" = "test" ]; then
  shift
  echo "[build] 运行单元测试: cargo test"
  exec "$CARGO" test "$@"
fi
exec "$CARGO" build --release "$@"
