# local-download-telegram-files

转发即下载、下完即删的 Telegram Bot（Rust 最小可运行版）。

- 免 Telegram API ID：走 Bot API，只需 @BotFather 发的 bot token
- 平台无关：纯 Rust（reqwest + rustls），无 openssl/C 库依赖，可在 NAS / 电脑 / Termux 构建
- 自动去重：以 Telegram 的 `file_unique_id` 为指纹，同一文件重复转发只下载一份（记录保存在 `downloads/.seen.json`，重启不丢）
- 扩展预留：下载目录按来源分组的开关与函数入口已留好

## 前置准备（Telegram 侧）

1. @BotFather `/newbot` 创建 bot，拿 token
2. `/setprivacy` 选该 bot → **Disable**（否则收不到群里普通文件消息）
3. 建群 → 拉 bot 进群 → 设管理员 → 打开**删除消息**权限

## 快速开始

```bash
# 1. 填配置
cp .env.example .env
#   编辑 .env，填入 TELEGRAM_BOT_TOKEN

# 2. 启动代理（Telegram 直连不通时必做）
#    把订阅地址写进 config/subscription.txt（一行 URL），然后：
bash tool/start-proxy.sh

# 3. 构建并运行
cargo run --release
```

构建产物在 `target/release/local-download-telegram-files`。

## 大文件（>20MB）

官方云端 Bot API 下载上限约 20MB。要下大文件，需自建 Local Bot API Server，
然后把 `.env` 的 `TELEGRAM_API_BASE` 改为本地服务地址（如 `http://127.0.0.1:8081`）。
最小版默认用云端，先转小文件验证即可。

## 目录结构

- `src/main.rs`：主逻辑（长轮询 → 识别文件消息 → 下载 → 可选删除）
- `tool/mihomo-amd64`：代理程序（已下载，被 .gitignore 忽略）
- `tool/start-proxy.sh`：代理启动脚本（从 config/subscription.txt 读订阅，不落明文到命令行历史）
- `downloads/`：下载落盘目录（自动生成，被忽略）

## 安全说明

- token、订阅地址都只在本地 `.env` / `config/subscription.txt`，均已 gitignore
- 这两个文件不要发给任何人，也不要提交到任何仓库
