# 阶段 C 待办（仍未做的部分）

> 背景：2026-12-16 完成了低风险部分——三个 god file 拆成子模块（api/{mod,download,range}、
> runtime/{ingest,scheduler,sender}、dedup/{state,coordinator}）+ 通知文案收敛到 message_policy。
> 2026-12-17 完成通知注册表重构（0.6.0）：批量通知、read/duplicate 默认静音、per-chat 串行队列均已实现。
> 以下保留的是**仍未实现**的项，需单独设计确认后再做。

## C2 遗留：命令鉴权顺序复核（✅ 已完成 2026-12-21）

`src/runtime/sender.rs`：原先 `/help`(:20) 与 `/mychatid`(:35) 在白名单校验之前。
- `/mychatid` 保持在前（有意：方便查 chat_id 来配白名单）；
- `/help` 已挪到白名单校验之后——只有授权群才响应，避免非白名单群触发 bot 回执。
- 已测试：编译通过、0 warning。

## C3. 显式任务状态机（✅ 已完成 0.8.0，见 20261221-C3显式状态机C4状态键统一-设计.MD）

当前状态分散：state.json 的 tasks 分节存 done/direct_link/downloading + pending/retry_at，
inbox 有 offset/pending/seen，没有统一的显式状态。
目标状态字符串：`received | queued | parsing | downloading | retry_wait | committing | done | failed | dead`。
关键不变量：offset 游标（接收水位）与 file_unique_id 下载状态彻底分名；每个新状态出现时
必须定义不变量并 grep 全部消费方（state-lifecycle-invariants）。
**此前用户多次强调"不动状态机"，此项默认不做，需明确推翻旧约束才启动。**

## C4. 状态键前缀统一（✅ 已完成 0.8.0，与 C3 一并落地）

提案键：`cursor:{bot_id}` / `file:{uid}` / `task:{chat}:{msg}:{uid}` / `switch:{chat}` /
`dedup:{chat}` / `dedup_pending:{chat}:{uid}` / `delete:{chat}:{msg}` / `resolver:{resolver_id}`。
现状：state.json 用分节（tasks/inbox/dedup/switches/pending_deletes），不是前缀键。
统一到前缀键意味着状态文件 schema 变更，需一次性迁移脚本（个人项目不写内置兼容层）。

## C5. 错误分类字符串补 `range_invalid(416)`（小改动）

当前 error_policy 的 ErrorKind 有 RateLimited/ServerError/TransferInterrupted/RangeUnsupported/
InvalidLink/Unknown；提案单列 `range_invalid(416)`。当前 416 在下载链路内按 Content-Range 判定，
未进入 error_policy 分类。若以后引入多路由，需复核 416 是否要成为独立分类。
