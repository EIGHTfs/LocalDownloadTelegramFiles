#!/usr/bin/env bash
# 构建本项目的统一入口：设置用户态工具链所需环境变量，再调 cargo。
# 需求：本机无系统 cc/ar，Rust 编译需要 C 工具链；工具链解包在项目 sysroot/ 内，不污染系统。
# 思路：把 sysroot 的 lib 目录加入 LD_LIBRARY_PATH（让 gcc 的 cc1 与 ar 的 libbfd 可加载），
#       把 cc 包装脚本所在目录加入 PATH（让 rustc/cc-rs 找到 cc），再执行 cargo build。
#       编译前自动校正 sysroot 链接脚本里的路径——仓库改名后旧绝对路径会失效，这里自动修复。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SYSROOT="$ROOT/sysroot"
TOOLBIN="$ROOT/tool/bin"

# 链接脚本里若还写着旧目录路径（仓库改名导致），重新运行修正脚本使其指向当前 ROOT。
# 需求：改名后编译不失败，且不要求用户记得手动重跑 fix。
# 思路：检测任一 .so 链接脚本是否含当前 ROOT 路径，缺失即视为过期，触发修正。
LIBM="$SYSROOT/usr/lib/x86_64-linux-gnu/libm.so"
if [ -f "$LIBM" ] && ! grep -qF "$ROOT" "$LIBM"; then
  echo "检测到 sysroot 链接脚本路径过期，自动修正..."
  python3 "$ROOT/tool/fix-sysroot-libc.py"
fi

export PATH="$TOOLBIN:$HOME/.cargo/bin:$PATH"
export CC="$TOOLBIN/cc"
export AR="$SYSROOT/usr/bin/x86_64-linux-gnu-ar"
export LD_LIBRARY_PATH="$SYSROOT/usr/lib/x86_64-linux-gnu:$SYSROOT/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

cd "$ROOT"
exec cargo build --release "$@"
