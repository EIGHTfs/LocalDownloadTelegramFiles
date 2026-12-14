#!/usr/bin/env bash
# 启动 mihomo 代理，供下载程序走 HTTPS_PROXY 访问 Telegram。
# 需求：订阅地址是敏感凭证，不能写死在脚本或提交仓库；程序外单独跑代理，和下载逻辑解耦。
# 思路：订阅从 config/subscription.txt 读取（用户自己填、已被 gitignore），
#       脚本动态生成 config.yaml 指向该订阅，再后台拉起 mihomo 监听 127.0.0.1:7890。
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOL_DIR="$PROJECT_DIR/tool"
CONFIG_DIR="$PROJECT_DIR/config"
SUB_FILE="$CONFIG_DIR/subscription.txt"
MIHOMO="$TOOL_DIR/mihomo-amd64"
MIHOMO_YAML="$CONFIG_DIR/mihomo.yaml"
PID_FILE="$TOOL_DIR/mihomo.pid"
LOG_FILE="$TOOL_DIR/mihomo.log"
PORT=7890

if [ ! -x "$MIHOMO" ]; then
  echo "找不到可执行的 mihomo: $MIHOMO" >&2
  exit 1
fi

if [ ! -s "$SUB_FILE" ]; then
  echo "订阅文件为空或不存在: $SUB_FILE" >&2
  echo "请把订阅地址（一行 URL）写进该文件后再启动。" >&2
  exit 1
fi

SUB_URL="$(head -n 1 "$SUB_FILE" | tr -d '\r\n')"
mkdir -p "$CONFIG_DIR"

# 订阅缓存必须与当前订阅一致：订阅 URL 更换后，旧缓存里的节点数量/内容仍是旧的，
# mihomo 会优先用缓存不重拉 → 节点数对不上（曾出现新订阅9个却显示19个旧节点）。
# 启动前删除所有缓存（注意 mihomo 以 config/ 为工作目录，path ./config/sub Providers.yaml
# 实际落在 config/config/ 下——必须递归找，不能只找一层）。缓存可被代理自动重建，无需保留。
find "$CONFIG_DIR" -type f -name 'sub Providers.yaml' -delete

# 生成 mihomo 配置：订阅作为 external-subscription 引入，本地不存节点明文。
cat > "$MIHOMO_YAML" <<EOF
port: $PORT
socks-port: 7891
mode: rule
log-level: info
external-controller: 127.0.0.1:9090
external-ui: ""

subscription-info:
  userinfo: []
external-subscription:
  - "$SUB_URL"

proxy-providers:
  sub:
    type: http
    url: "$SUB_URL"
    interval: 3600
    path: ./config/sub Providers.yaml
    health-check:
      enable: true
      interval: 600
      url: https://www.gstatic.com/generate_204

proxy-groups:
  # 手动选择节点：不用 url-test 自动测速。
  # 原因：自动测速用 Google(gstatic) 探测，选出的节点对 Telegram 可能不通（曾选中一个节点导致 getUpdates 超时、大文件断流）。
  # 固定用对 Telegram + 解析站都稳定的节点，由外部 API 显式切换。
  - name: PROXY
    type: select
    proxies: []
    use:
      - sub

rules:
  - MATCH,PROXY
EOF

# 已在跑就不重复启动。
if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  echo "mihomo 已在运行 (PID $(cat "$PID_FILE"))"
  exit 0
fi

cd "$CONFIG_DIR"
nohup "$MIHOMO" -d "$CONFIG_DIR" -f "$MIHOMO_YAML" > "$LOG_FILE" 2>&1 &
echo $! > "$PID_FILE"
sleep 2

if kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  echo "mihomo 已启动 (PID $(cat "$PID_FILE"))，HTTP 代理 127.0.0.1:$PORT"
  echo "日志: $LOG_FILE"
else
  echo "mihomo 启动失败，查看日志: $LOG_FILE" >&2
  tail -20 "$LOG_FILE" >&2
  exit 1
fi
