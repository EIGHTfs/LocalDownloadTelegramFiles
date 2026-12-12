#!/usr/bin/env python3
# 修正 sysroot 里链接脚本的绝对路径，并补齐本机运行库。
# 需求：Debian 的 *.so 链接脚本写死 /lib/x86_64-linux-gnu，本机（群晖）库在 /lib64；
#       rust-lld 会用 --sysroot 再拼一次前缀，脚本里必须是 sysroot 内正确的目标路径。
# 思路：用正则替换 GROUP(...) 里的整段路径（幂等，重跑不会路径叠加）；
#       从本机 /lib64 复制所需的 .so.N 真实库到 sysroot，供链接器解析。

import os
import re
import shutil

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SYSROOT = os.path.join(ROOT, "sysroot")
LIBDIR = os.path.join(SYSROOT, "usr", "lib", "x86_64-linux-gnu")
ALTDIR = os.path.join(SYSROOT, "lib", "x86_64-linux-gnu")
os.makedirs(ALTDIR, exist_ok=True)

# 从本机 /lib64 复制 libc 与数学/线程等运行库到 sysroot（本机 glibc 2.36）。
# 这些是链接时 -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc 解析所需。
NEEDED_SO = [
    "libc.so.6", "ld-linux-x86-64.so.2", "libm.so.6", "libpthread.so.0",
    "libdl.so.2", "librt.so.1", "libutil.so.1", "libgcc_s.so.1",
    "libmvec.so.1", "libcrypt.so.1",
]
for name in NEEDED_SO:
    src = os.path.join("/lib64", name)
    if not os.path.exists(src):
        continue
    for dest_dir in (LIBDIR, ALTDIR):
        dest = os.path.join(dest_dir, name)
        if not os.path.exists(dest):
            shutil.copy2(src, dest)
            print(f"复制 {name} -> {dest_dir}")

# 幂等改写链接脚本：把 GROUP(...) 中任意绝对路径替换为 libdir 下同名文件。
def rewrite_script(path):
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        content = fh.read()
    if "GNU ld script" not in content:
        return

    def repl(match):
        token = match.group(0).strip()
        basename = os.path.basename(token)
        # 统一指向 sysroot 内的 libdir；ld-linux 指向 altdir。
        target_dir = ALTDIR if basename.startswith("ld-linux") else LIBDIR
        return os.path.join(target_dir, basename)

    # 匹配 GROUP(...) 及其内部 AS_NEEDED(...) 里的绝对路径（.so.N 与 .a 静态库都要）。
    new = re.sub(r"/[^\s()]+\.(?:so(?:\.\d+)*|a)", repl, content)
    if new != content:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(new)
        print(f"改写链接脚本: {os.path.basename(path)}")

for name in ("libc.so", "libm.so", "libpthread.so", "libdl.so", "librt.so", "libutil.so", "libgcc_s.so"):
    rewrite_script(os.path.join(LIBDIR, name))

print("链接脚本与运行库修正完成")
