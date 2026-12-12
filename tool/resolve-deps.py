#!/usr/bin/env python3
# 递归解析 Debian 包依赖并下载全部 .deb 到 debs/。
# 需求：本机无 C 编译器，需为用户态 gcc 准备完整依赖闭包，但不污染系统。
# 思路：读 bookworm Packages 索引建立 包名->记录 映射；从根包出发递归 Depends/Pre-Depends，
#       跳过本机已存在的 libc6/libstdc++6/libgcc-s1（用系统版本， ABI 由 glibc 2.36 保证），
#       其余包按索引里的 Filename 下载。版本约束只做包名级闭包（取索引默认版本），
#       对用户态工具链足够，不参与系统 dpkg 安装。

import gzip
import os
import re
import subprocess
import sys
import urllib.request

MIRROR = os.environ.get("DEB_MIRROR", "https://mirrors.tuna.tsinghua.edu.cn/debian")
INDEX = "/tmp/bookworm-pkgs.gz"
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "debs")
os.makedirs(OUT, exist_ok=True)

ROOT_PACKAGES = [
    "gcc-12",
    "binutils",
    "libc6-dev",
    "linux-libc-dev",
    "libstdc++-12-dev",
]

# 这些库用系统已有的（glibc 2.36 / gcc12 运行时），不重复解包，避免覆盖系统 so。
SYSTEM_PROVIDED = {
    "libc6", "libstdc++6", "libgcc-s1", "libgcc1",
    "dpkg", "libc-bin",
}


def parse_index():
    packages = {}
    with gzip.open(INDEX, "rt", encoding="utf-8", errors="replace") as fh:
        record = {}
        for line in fh:
            line = line.rstrip("\n")
            if not line:
                name = record.get("Package")
                if name and name not in packages:
                    packages[name] = record
                record = {}
                continue
            if ":" in line and not line.startswith(" "):
                key, _, value = line.partition(":")
                record[key] = value.strip()
    return packages


def dep_names(record):
    names = []
    for field in ("Depends", "Pre-Depends"):
        value = record.get(field, "")
        for part in value.split(","):
            part = part.strip()
            if not part:
                continue
            # 去掉版本约束与架构限定。
            name = re.split(r"[ (\[]", part)[0].strip()
            if ":" in name:
                name = name.split(":")[-1]
            if name:
                names.append(name)
    return names


def main():
    if not os.path.exists(INDEX):
        print("缺少 Packages 索引，请先运行 fetch-toolchain.sh", file=sys.stderr)
        sys.exit(1)

    packages = parse_index()
    seen = set()
    queue = list(ROOT_PACKAGES)
    downloaded = 0

    while queue:
        name = queue.pop(0)
        if name in seen or name in SYSTEM_PROVIDED:
            continue
        seen.add(name)

        record = packages.get(name)
        if not record:
            print(f"警告：索引中找不到 {name}", file=sys.stderr)
            continue

        for dep in dep_names(record):
            if dep not in seen and dep not in SYSTEM_PROVIDED:
                queue.append(dep)

        filename = record.get("Filename", "")
        if not filename:
            continue
        basename = os.path.basename(filename)
        target = os.path.join(OUT, basename)
        if os.path.exists(target) and os.path.getsize(target) > 0:
            print(f"已存在: {basename}")
            continue

        url = f"{MIRROR}/{filename}"
        print(f"下载: {name} -> {basename}")
        try:
            urllib.request.urlretrieve(url, target)
            downloaded += 1
        except Exception as exc:
            print(f"下载失败 {basename}: {exc}", file=sys.stderr)
            if os.path.exists(target):
                os.remove(target)

    print(f"完成：新下载 {downloaded} 个包，总计 {len(os.listdir(OUT))} 个 .deb")


if __name__ == "__main__":
    main()
