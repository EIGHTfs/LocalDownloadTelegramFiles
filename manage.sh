#!/bin/bash
# 项目启停脚本：start / stop / restart / status（默认 restart）。
# 需求：bot 用 spawn_blocking 起 curl 子进程，单纯 kill bot PID 会让 curl 变孤儿继续写文件。
# 思路：setsid 启动让 bot 成为独立进程组 leader；stop 用 kill -TERM -PGID 杀掉整组（bot + curl）。
#       PID 文件存 bot 进程组 id（=bot 主进程 pid）。

set -u
ROOT="$(cd "$(dirname "$0")" && pwd)"
PID_FILE="$ROOT/local-download-telegram-files.pid"
BIN="$ROOT/target/release/local-download-telegram-files"
LOG="$ROOT/bot.log"

# 停服：先 TERM 整个进程组，等待；仍有残留则 KILL。
stop_bot() {
    if [ ! -f "$PID_FILE" ]; then
        echo "未运行（无 PID 文件）"
        return 0
    fi
    local pgid
    pgid=$(cat "$PID_FILE")
    if ! kill -0 "$pgid" 2>/dev/null; then
        echo "进程组 $pgid 已不存在，清理 PID 文件"
        rm -f "$PID_FILE"
        return 0
    fi
    echo "停止进程组 $pgid（含 bot 与 curl 子进程）"
    kill -TERM -- "-$pgid" 2>/dev/null
    sleep 3
    if kill -0 "$pgid" 2>/dev/null; then
        echo "进程组仍存活，强制 KILL"
        kill -KILL -- "-$pgid" 2>/dev/null
        sleep 1
    fi
    # 兜底：按命令行精确匹配本项目的 curl，避免误杀其它下载。
    local leftover
    leftover=$(ps -eo pid,args 2>/dev/null | grep "[c]url.*$ROOT/downloads" | awk '{print $1}')
    if [ -n "$leftover" ]; then
        echo "清理残留 curl: $leftover"
        kill -TERM $leftover 2>/dev/null
    fi
    rm -f "$PID_FILE"
    echo "已停止"
}

start_bot() {
    if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
        echo "已在运行 PID=$(cat "$PID_FILE")"
        return 0
    fi
    if [ ! -x "$BIN" ]; then
        echo "二进制不存在，请先 bash build.sh"
        return 1
    fi
    # setsid 让 bot 成为新进程组 leader，pgid = 其 pid。
    # bot.log 每次启动清空（只保留本次运行的日志）；完整历史在 logs/ 目录由程序自身轮转记录。
    # 关键：必须先 cd 到项目根再 exec——bot 用相对路径找 .env/config/downloads，
    #       若继承调用者 cwd（如 ~），会报 "TELEGRAM_BOT_TOKEN 未设置" 而启动失败。
    : > "$LOG"
    setsid bash -c 'cd "$1" && exec "$2"' _ "$ROOT" "$BIN" >> "$LOG" 2>&1 < /dev/null &
    local pid=$!
    echo "$pid" > "$PID_FILE"
    sleep 5
    if kill -0 "$pid" 2>/dev/null; then
        echo "已启动 PID/PGID=$pid（日志 $LOG）"
    else
        echo "启动失败，查看 $LOG"
        rm -f "$PID_FILE"
        return 1
    fi
}

status_bot() {
    if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
        local pgid
        pgid=$(cat "$PID_FILE")
        echo "运行中 PID/PGID=$pgid"
        ps -o pid,etime,stat,cmd -p "$pgid" 2>/dev/null
        echo "子进程（curl 等）:"
        ps -eo pid,ppid,etime,comm 2>/dev/null | awk -v p="$pgid" '$2==p || $1==p'
    else
        echo "未运行"
    fi
}

case "${1:-restart}" in
    start) start_bot ;;
    stop) stop_bot ;;
    restart) stop_bot; start_bot ;;
    status) status_bot ;;
    *) echo "用法: $0 {start|stop|restart|status}"; exit 1 ;;
esac
