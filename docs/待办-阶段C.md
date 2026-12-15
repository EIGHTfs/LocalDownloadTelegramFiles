# 阶段 C 待办（低风险重构已完成后的新功能，均未实现）

> 背景：2026-12-16 完成了低风险部分——三个 god file 拆成子模块（api/{mod,download,range}、
> runtime/{ingest,scheduler,sender}、dedup/{state,coordinator}）+ 通知文案收敛到 message_policy。
> 以下是提案中**尚未实现**的部分，属于新功能/核心重构，需要单独设计确认后再做。

## C1. 三分流路由（新功能）
当前只有二分：`size <= BOT_API_MAX_DOWNLOAD_MB(20)` → Bot API；否则 → 解析站。
目标模板：
```text
official_bot_api : size <= official_max_mb(20)
resolver         : official_max_mb < size <= resolver_max_mb(1024)
local_bot_api    : resolver_max_mb < size <= local_max_mb(1900)
unsupported      : size > local_max_mb
fallback         : resolver 失败 → local_bot_api（仅在 <=local_max_mb 且公开限制可绕过时）
```
前置条件：local_bot_api 端点要先可用（自建 telegram-bot-api --local 或 MTProto 兼容服务）。
日志字段：`route size fallback chat_id message_id uid`。

## C2. 批量通知 + per-chat 令牌桶（新功能，解决刷屏）
当前"已读取消息""已添加下载"逐条发。目标配置：
```env
NOTIFY_READ=false
NOTIFY_DUPLICATE=false
NOTIFY_BATCH_WINDOW_SECS=8
NOTIFY_BATCH_MAX_ITEMS=10
CHAT_RATE_LIMIT_PER_MIN=12
```
模板：`已添加批量: 📥 已添加 {count} 个下载：\n{items}`、`已完成批量: ✅ 已完成 {count} 个：\n{items}`，
`{items}` = `- {file_name} ({size_mb}MB, {route})`。汇总消息与原消息删除进同一 per-chat 串行队列。
注意：命令鉴权顺序（/help 当前在白名单校验前）需一并复核。

## C3. 显式任务状态机（核心重构，风险最高）
当前状态分散：state.json 的 tasks 分节存 done/direct_link/downloading + pending/retry_at，
inbox 有 offset/pending/seen，没有统一的显式状态。
目标状态字符串：`received | queued | parsing | downloading | retry_wait | committing | done | failed | dead`。
关键不变量：offset 游标（接收水位）与 file_unique_id 下载状态彻底分名；每个新状态出现时
必须定义不变量并 grep 全部消费方（state-lifecycle-invariants）。
**此前用户多次强调"不动状态机"，此项默认不做，需明确推翻旧约束才启动。**

## C4. 状态键前缀统一（低价值，可与 C3 一起做）
提案键：`cursor:{bot_id}` / `file:{uid}` / `task:{chat}:{msg}:{uid}` / `switch:{chat}` /
`dedup:{chat}` / `dedup_pending:{chat}:{uid}` / `delete:{chat}:{msg}` / `resolver:{resolver_id}`。
现状：state.json 用分节（tasks/inbox/dedup/switches/pending_deletes），不是前缀键。
统一到前缀键意味着状态文件 schema 变更，需一次性迁移脚本（个人项目不写内置兼容层）。

## C5. 错误分类字符串补 `range_invalid(416)`（小改动）
当前 error_policy 的 ErrorKind 有 RateLimited/ServerError/TransferInterrupted/RangeUnsupported/
InvalidLink/Unknown；提案单列 `range_invalid(416)`。当前 416 在下载链路内按 Content-Range 判定，
未进入 error_policy 分类。若 C1 引入多路由，需复核 416 是否要成为独立分类。
