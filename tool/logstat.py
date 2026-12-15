#!/usr/bin/env python3
"""只读分析本项目 JSONL 日志（tracing JSON layer 产出），不修改任何日志。

用法：
  python3 tool/logstat.py size [--date YYYY-MM-DD] [--top N]
      # 统计"下载完成"的文件大小分布：分桶计数 + 总大小 + 最大 N 个文件
  python3 tool/logstat.py speed [--date YYYY-MM-DD]
      # 按站点/通道统计下载速度（平均/最大 MB/s）与样本数
  python3 tool/logstat.py errors [--date YYYY-MM-DD] [--limit N]
      # 列出 WARN/ERROR 摘要（去重计数 + 最近 N 条）
  python3 tool/logstat.py tail [--date YYYY-MM-DD] [--limit N] [--level LEVEL] [--grep TEXT]
      # 最近 N 条日志，可按 level / 消息文本过滤

默认读取 logs/ 下所有 .jsonl；--date 只读指定日期（匹配文件名里的 YYYY-MM-DD）。
路径相对脚本所在项目根推导，不硬编码绝对路径。
"""
import argparse
import collections
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOG_DIR = ROOT / "logs"

# 大小分桶（字节上界, 标签）。按人能理解的量级划分。
SIZE_BUCKETS = [
    (1 * 1024 * 1024, "<1MB"),
    (5 * 1024 * 1024, "1-5MB"),
    (20 * 1024 * 1024, "5-20MB"),
    (100 * 1024 * 1024, "20-100MB"),
    (500 * 1024 * 1024, "100-500MB"),
    (1024 * 1024 * 1024, "500MB-1GB"),
    (float("inf"), ">1GB"),
]


def load_records(date_filter):
    files = []
    if not LOG_DIR.is_dir():
        return []
    for path in sorted(LOG_DIR.glob("*.jsonl")):
        if date_filter and date_filter not in path.name:
            continue
        files.append(path)
    for path in files:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                try:
                    record = json.loads(line)
                except (ValueError, TypeError):
                    continue
                if isinstance(record, dict):
                    yield record


def size_bucket(num_bytes):
    for upper, label in SIZE_BUCKETS:
        if num_bytes < upper:
            return label
    return SIZE_BUCKETS[-1][1]


def cmd_size(args):
    counts = collections.Counter()
    total = 0
    samples = []
    completed = 0
    seen = set()  # 同一文件的两条"下载完成"日志去重：unique_id + size_bytes
    for record in load_records(args.date):
        if record.get("message") != "下载完成":
            continue
        size = record.get("size_bytes")
        if not isinstance(size, (int, float)) or size <= 0:
            continue
        span = record.get("span") or {}
        unique_id = span.get("unique_id") or record.get("unique_id") or ""
        file_name = span.get("file") or record.get("file") or "?"
        dedup_key = (unique_id, int(size), file_name)
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        completed += 1
        total += size
        counts[size_bucket(size)] += 1
        samples.append((size, file_name, record.get("channel", ""), record.get("site", "")))

    print(f"下载完成文件: {completed} 个（已按文件去重）| 总大小: {total / 1024**3:.2f} GiB")
    print("大小分布:")
    for _, label in SIZE_BUCKETS:
        count = counts.get(label, 0)
        bar = "#" * min(60, count)
        print(f"  {label:>10s} | {count:>5d} | {bar}")
    if args.top and samples:
        print(f"最大的 {min(args.top, len(samples))} 个文件:")
        for size, name, channel, site in sorted(samples, reverse=True)[: args.top]:
            print(f"  {size / 1024**2:9.1f} MB | {channel:8s} | {name}")


def cmd_speed(args):
    stats = collections.defaultdict(list)
    for record in load_records(args.date):
        if record.get("message") != "下载完成":
            continue
        speed = record.get("speed_mbps")
        size = record.get("size_bytes")
        if not isinstance(speed, (int, float)) or not isinstance(size, (int, float)):
            continue
        key = (record.get("channel", "?"), (record.get("site") or "bot_api").replace("https://", ""))
        stats[key].append((speed, size))
    print("按通道/站点统计速度:")
    for (channel, site), rows in sorted(stats.items(), key=lambda item: -len(item[1])):
        speeds = [row[0] for row in rows]
        total_mb = sum(row[1] for row in rows) / 1024**2
        print(f"  {channel:8s} {site[:40]:40s} | n={len(rows):4d} | avg={sum(speeds)/len(speeds):.2f} MB/s | max={max(speeds):.2f} | total={total_mb:.0f} MB")


def cmd_errors(args):
    counts = collections.Counter()
    recent = []
    for record in load_records(args.date):
        if record.get("level") not in ("WARN", "ERROR"):
            continue
        message = record.get("message", "")
        reason = (record.get("error") or record.get("reason") or "").strip()
        key = f"{message} | {reason[:80]}"
        counts[key] += 1
        recent.append((record.get("timestamp", ""), message, reason[:100]))
    print("WARN/ERROR 汇总（去重计数）:")
    for key, count in counts.most_common(20):
        print(f"  {count:>5d} x {key}")
    if args.limit and recent:
        print(f"最近 {min(args.limit, len(recent))} 条:")
        for timestamp, message, reason in recent[-args.limit :]:
            print(f"  {timestamp[11:19]} {message} | {reason}")


def cmd_tail(args):
    rows = []
    for record in load_records(args.date):
        if args.level and record.get("level") != args.level:
            continue
        if args.grep:
            haystack = json.dumps(record, ensure_ascii=False)
            if args.grep.lower() not in haystack.lower():
                continue
        rows.append(record)
    for record in rows[-args.limit :]:
        file_name = (record.get("span") or {}).get("file", "")
        print(f"{record.get('timestamp','')[11:19]} {record.get('level',''):5s} {record.get('message','')} | {file_name} | {(record.get('error') or '')[:100]}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--date", help="只统计指定日期 YYYY-MM-DD（匹配日志文件名）")
    sub = parser.add_subparsers(dest="command", required=True)
    p_size = sub.add_parser("size", help="下载文件大小分布")
    p_size.add_argument("--top", type=int, default=0, help="额外列出最大的 N 个文件")
    sub.add_parser("speed", help="按通道/站点统计速度")
    p_err = sub.add_parser("errors", help="WARN/ERROR 汇总")
    p_err.add_argument("--limit", type=int, default=0, help="额外列出最近 N 条")
    p_tail = sub.add_parser("tail", help="最近日志")
    p_tail.add_argument("--limit", type=int, default=20)
    p_tail.add_argument("--level", help="按 level 过滤（INFO/WARN/ERROR）")
    p_tail.add_argument("--grep", help="按消息文本过滤")
    args = parser.parse_args()
    {"size": cmd_size, "speed": cmd_speed, "errors": cmd_errors, "tail": cmd_tail}[args.command](args)


if __name__ == "__main__":
    try:
        main()
    except BrokenPipeError:
        sys.exit(0)
