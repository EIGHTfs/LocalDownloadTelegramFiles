#!/usr/bin/env bash
# 把 debs/ 里的 .deb 解包到 sysroot/，得到用户态 gcc 工具链。
# 需求：本机无 C 编译器，Rust 编译需要 cc；系统目录不可写也不该污染。
# 思路：dpkg-deb -x 直接解包（不执行 maintainer script、不注册 dpkg），
#       解包后用 sysroot/usr/bin/gcc-12 作为 linker 交给 cargo/rustc。
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
DEBS="$ROOT/debs"
SYSROOT="$ROOT/sysroot"

mkdir -p "$SYSROOT"
count=0
for deb in "$DEBS"/*.deb; do
  [ -f "$deb" ] || continue
  dpkg-deb -x "$deb" "$SYSROOT"
  count=$((count + 1))
done
echo "解包 $count 个 .deb 到 $SYSROOT"

# 解包会覆盖 libc.so 链接脚本，必须在解包后修正其中写死的绝对路径（本机 libc 在 /lib64）。
python3 "$HERE/fix-sysroot-libc.py"

# 找 gcc、ld、as 等可执行文件，建统一入口链接。
# gcc-12 在 Debian 里是指向 x86_64-linux-gnu-gcc-12 的软链，解包后软链可能不可用，直接用真实文件。
GCC="$(find "$SYSROOT/usr/bin" -name 'x86_64-linux-gnu-gcc-12' -type f 2>/dev/null | head -1)"
if [ -z "$GCC" ]; then
  GCC="$(find "$SYSROOT/usr/bin" -name 'gcc-12' -type f 2>/dev/null | head -1)"
fi
if [ -z "$GCC" ]; then
  echo "找不到 gcc-12，解包失败" >&2
  exit 1
fi
echo "使用 gcc: $GCC"

# 建 cc 包装脚本：gcc 需要在 sysroot 里找 crt 启动文件、头文件与 libgcc。
# 用 -B 指定 crt 搜索路径，-isystem 指定头文件；动态库用系统 /lib64 的（glibc 2.36 一致）。
GCC_LIB="$(dirname "$(find "$SYSROOT/usr/lib/gcc" -name 'crtbegin.o' 2>/dev/null | head -1)")"
mkdir -p "$ROOT/tool/bin"
cat > "$ROOT/tool/bin/cc" <<EOF
#!/usr/bin/env bash
# gcc 的 cc1/cc1plus 等子程序需要 sysroot 里的运行库（libisl/libgmp/libmpfr/libmpc）。
export LD_LIBRARY_PATH="$SYSROOT/usr/lib/x86_64-linux-gnu:$SYSROOT/lib/x86_64-linux-gnu\${LD_LIBRARY_PATH:+:\$LD_LIBRARY_PATH}"
# gcc 用 execvp 找 as/ld，需要把 sysroot 的 bin 目录加入 PATH。
export PATH="$SYSROOT/usr/bin:\$PATH"
exec "$GCC" -B"$GCC_LIB" -B"$SYSROOT/usr/lib/x86_64-linux-gnu" -isystem "$SYSROOT/usr/include" -isystem "$SYSROOT/usr/include/x86_64-linux-gnu" "\$@"
EOF
chmod 755 "$ROOT/tool/bin/cc"
echo "cc 包装脚本: $ROOT/tool/bin/cc"
echo "gcc lib 目录: $GCC_LIB"

# 验证：用 cc 编译一个 hello（静态/动态各试一次）。
printf '#include <stdio.h>\nint main(){printf("sysroot gcc works\\n");return 0;}\n' > /tmp/sysroot-gcc-test.c
"$ROOT/tool/bin/cc" /tmp/sysroot-gcc-test.c -o /tmp/sysroot-gcc-test 2>&1
if [ -x /tmp/sysroot-gcc-test ]; then
  /tmp/sysroot-gcc-test
  echo "用户态 gcc 编译测试通过"
else
  echo "用户态 gcc 编译测试失败，查看上方错误" >&2
  exit 1
fi
