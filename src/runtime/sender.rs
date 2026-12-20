use super::AppState;
use local_download_telegram_files::notify::{self, NotifyEvent, NotifyPayload, NotifySender, StatusReplyKind};
use crate::tasks;
use local_download_telegram_files::{
    api, dedup, dedup_store, message, resolver_store, switches,
};
use local_download_telegram_files::dedup_store::PendingDedup;
use serde_json::{json, Value};
use tracing::Instrument;



pub(crate) fn handle_message(state: &AppState, msg: &Value) -> bool {
    let Some((chat_id, message_id)) = tasks::message_identity(msg) else {
        return false;
    };

    // /mychatid 命令：回复当前 chat id，方便使用者把群加入白名单。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        if text.trim().starts_with("/mychatid") {
            let reply = format!("此群 chat_id: {}", chat_id);
            // 注意：命令回复是异步的，但这里句柄需要 tokio runtime；放在 spawn 里执行。
            let client = state.bot_api_client.clone();
            let base = state.config.base.clone();
            tokio::spawn(
                async move {
                    if let Err(err) = api::send_ephemeral_status(&client, &base, chat_id, None, &reply, StatusReplyKind::SwitchCommand).await {
                        tracing::warn!(error = %err, "回复 /mychatid 失败");
                    }
                }
                .instrument(tracing::info_span!("mychatid", chat_id)),
            );
            return false;
        }
    }

    // 白名单过滤：只有显式授权的群才处理文件。
    if !state.config.allowed_chats.contains(&chat_id) {
        tracing::debug!(chat_id, "群不在白名单，跳过");
        return false;
    }

    // /help：回执命令清单（与启动时 setMyCommands 注册的内容一致）。
    // 放在白名单校验之后：只有授权群才响应，避免非白名单群触发 bot 回执。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        if text.trim().split_whitespace().next().unwrap_or("").split('@').next().unwrap_or("") == "/help" {
            let help_text = "可用命令：\n/help 查看帮助\n/mychatid 查看当前聊天 ID\n/switch on|off|status 按群开关自动下载\n/dedup 去重清理；on|off|status 自动去重开关\n/reload 热重载解析站配置（管理员）";
            let client = state.bot_api_client.clone();
            let base = state.config.base.clone();
            tokio::spawn(async move {
                if let Err(err) = api::send_ephemeral_status(
                    &client, &base, chat_id, Some(message_id), help_text, StatusReplyKind::SwitchCommand,
                ).await {
                    tracing::warn!(error = %err, "发送 /help 回执失败");
                }
            }.instrument(tracing::info_span!("help_command", chat_id, message_id)));
            return false;
        }
    }

    // /switch 指令：仅白名单群可用，且必须在文件处理之前。
    // 需求：默认关闭——白名单群也要管理员 /switch on 才会下载。
    // 思路：指令需异步调 getChatMember 校验管理员，spawn 异步任务，同步主循环不等待。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        let first_token = text.split_whitespace().next().unwrap_or("");
        let command = first_token.split('@').next().unwrap_or("");
        if command == "/switch" {
            let owned_msg = msg.clone();
            let client = state.bot_api_client.clone();
            let base = state.config.base.clone();
            let switch_store = state.switches.clone();
            tokio::spawn(
                async move {
                    if let Err(err) =
                        handle_switch_command(&client, &base, &switch_store, &owned_msg, chat_id, message_id).await
                    {
                        tracing::warn!(error = %err, "处理 /switch 指令失败");
                    }
                }
                .instrument(tracing::info_span!("switch_command", chat_id, message_id)),
            );
            return false;
        }
    }

    // /dedup 指令：仅白名单群可用，且必须在文件处理之前。
    // 需求：/dedup=手动清理一次，/dedup on|off=自动去重开关（默认关），status=查询。
    //       仅群管理员可操作；异步校验管理员后 spawn，同步主循环不等待。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        let first_token = text.split_whitespace().next().unwrap_or("");
        let command = first_token.split('@').next().unwrap_or("");
        if command == "/dedup" {
            let owned_msg = msg.clone();
            let client = state.bot_api_client.clone();
            let base = state.config.base.clone();
            let dedup_store = state.dedup_store.clone();
            tokio::spawn(
                async move {
                    if let Err(err) =
                        handle_dedup_command(&client, &base, &dedup_store, &owned_msg, chat_id, message_id).await
                    {
                        tracing::warn!(error = %err, "处理 /dedup 指令失败");
                    }
                }
                .instrument(tracing::info_span!("dedup_command", chat_id, message_id)),
            );
            return false;
        }
    }

    // /reload 指令：仅白名单群可用，管理员校验后热重载 resolvers.json（不必重启）。
    // 需求：/reload 在文件处理之前，避免把命令消息当文件派发；同步主循环不等待，spawn 处理。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        let first_token = text.split_whitespace().next().unwrap_or("");
        let command = first_token.split('@').next().unwrap_or("");
        if command == "/reload" {
            let owned_msg = msg.clone();
            let client = state.bot_api_client.clone();
            let base = state.config.base.clone();
            let resolver_store = state.resolver_store.clone();
            tokio::spawn(
                async move {
                    if let Err(err) =
                        handle_reload_command(&client, &base, &resolver_store, &owned_msg, chat_id, message_id).await
                    {
                        tracing::warn!(error = %err, "处理 /reload 指令失败");
                    }
                }
                .instrument(tracing::info_span!("reload_command", chat_id, message_id)),
            );
            return false;
        }
    }

    let Some(meta) = message::extract_file_meta(msg) else {
        return false;
    };

    // 按群开关：默认关闭——未 /switch on 的白名单群不下载、不删消息，只回 ephemeral 提示。
    // 需求：关闭期间的消息不补处理（不回溯），直接跳过。
    if !state.switches.is_on(chat_id) {
        tracing::debug!(chat_id, "自动下载已关闭，跳过文件消息");
        spawn_status_reply(state, chat_id, message_id, "自动下载已关闭，已跳过".to_string(), StatusReplyKind::SwitchCommand);
        return false;
    }

    let size_hint = msg
        .get("document")
        .and_then(|d| d.get("file_size"))
        .and_then(|v| v.as_u64())
        .or_else(|| {
            msg.get("video")
                .and_then(|v| v.get("file_size"))
                .and_then(|v| v.as_u64())
        });
    // 日志里只记数值，不输出 Some(...) 这种 Debug 噪音；0 表示消息没带 size_hint。
    tracing::info!(
        file = %meta.name,
        unique_id = %meta.file_unique_id,
        size_hint = size_hint.unwrap_or(0),
        "收到文件消息"
    );

    // 已占用路径 = 其它 pending 任务的 save_path（排除同一 uid 的旧记录，避免把自己挤到后缀）。
    let occupied: Vec<String> = state
        .coordinator
        .pending_save_path_entries()
        .into_iter()
        .filter(|(uid, _path)| uid != &meta.file_unique_id)
        .map(|(_uid, path)| path)
        .collect();
    let save_path = message::path_for_message(
        &state.config.download_dir,
        msg,
        &meta.name,
        &meta.file_unique_id,
        state.config.group_by_source,
        &state.config.dir_template,
        &occupied,
    );
    let task = dedup::PendingTask {
        attempts: 0,
        file_id: meta.file_id.clone(),
        file_unique_id: meta.file_unique_id.clone(),
        message_id,
        chat_id, // 记录来源群，恢复完成时据此删消息/发回复
        chat_username: message::chat_username(msg), // 公开群 username：自动取，不写死配置
        size: meta.file_size,   // 大小分流依据（Bot API 视角的文件大小）
        retry_at: 0,            // 新任务立即可跑
        name: meta.name.clone(),
        save_path: save_path.to_string_lossy().to_string(),
    };
    let (acquired, resume) = state.coordinator.try_acquire(&task);
    if !acquired {
        tracing::debug!("跳过（已完成或正在下载中）");
        // 自动去重开：真删重复文件消息 + 发一条自毁提示，不记 pending。
        // 自动去重关（默认）：照旧发常驻"跳过重复"提示，但要拿到回复 message_id
        //   记进 pending 供 /dedup 手动清理；delete_after 旧逻辑保持不变。
        let auto_dedup = state.dedup_store.is_auto(chat_id);
        let client = state.bot_api_client.clone();
        let base = state.config.base.clone();
        let dedup_store = state.dedup_store.clone();
        let delete_after = state.config.delete_after;
        let payload = NotifyPayload {
            file_name: meta.name.clone(),
            size_bytes: meta.file_size,
            url: None,
            reason: None,
        };
        tracing::info!(auto_dedup, message_id, file = %meta.name, "重复文件跳过下载");
        tokio::spawn(
            async move {
                if auto_dedup {
                    // 先落盘待清理记录（崩溃/重启后启动恢复补删），删成功后再移除。
                    // reply_message_id=0 表示没有需要清理的常驻回复（提示自身按 TTL 自毁）。
                    match dedup_store.add_pending(PendingDedup {
                        chat_id,
                        dup_message_id: message_id,
                        reply_message_id: 0,
                    }) {
                        Ok(()) => tracing::info!(message_id, "自动去重：已登记待清理"),
                        Err(err) => tracing::warn!(message_id, error = %err, "自动去重：登记待清理失败"),
                    }
                    // 提示按策略自毁，不常驻；用 DedupNotice 的 TTL（默认 30s）。
                    // 先发提示再删重复消息：reply_to 指向尚存在的消息，避免 Telegram 拒绝挂回复。
                    let reply_text = notify::render_duplicate(&payload);
                    if let Err(err) = api::send_self_destruct_hint(
                        &client, &base, chat_id, Some(message_id), &reply_text, StatusReplyKind::DedupNotice,
                    ).await {
                        tracing::warn!(error = %err, "发送自动去重提示失败");
                    } else {
                        tracing::info!(message_id, "自动去重：已发自毁提示");
                    }
                    // 自动模式：删除重复文件消息。
                    match api::delete_message(&client, &base, chat_id, message_id).await {
                        Ok(()) => {
                            tracing::info!(message_id, "自动去重：已删除重复文件消息");
                            if let Err(err) = dedup_store.remove_pending(chat_id, message_id) {
                                tracing::warn!(message_id, error = %err, "自动去重：移除待清理记录失败");
                            }
                        }
                        Err(err) => tracing::warn!(message_id, error = %err, "自动去重：删除重复文件消息失败"),
                    }
                    return;
                }
                // 默认（自动关）：走注册表 emit_notify(Duplicate)，拿到回复 id 记入 pending
                //   供手动 /dedup 清理；静音时不发回复但仍记 pending（reply_message_id=0）。
                // 走注册表 emit_notify(Duplicate)：静音时不发回复，但**仍记 pending**
                // （reply_message_id=0 表示无回复可清），这样 /dedup 仍能清掉重复文件消息。
                let sender = NotifySender {
                    client: &client,
                    base: &base,
                    chat_id,
                    reply_to: Some(message_id),
                };
                let reply_message_id = match notify::emit_notify(NotifyEvent::Duplicate, &sender, &payload).await {
                    Ok(Some(id)) => id,
                    Ok(None) => 0,
                    Err(err) => {
                        tracing::warn!(error = %err, "发送跳过重复提示失败");
                        0
                    }
                };
                match dedup_store.add_pending(PendingDedup {
                    chat_id,
                    dup_message_id: message_id,
                    reply_message_id,
                }) {
                    Ok(()) => tracing::info!(message_id, reply_message_id, "已记录待清理重复消息"),
                    Err(err) => tracing::warn!(error = %err, "记录待清理重复消息失败"),
                }
                // 跳过重复消息时是否删原消息：delete_after 总开关 + 注册表 duplicate 声明决定。
                if delete_after && notify::registry().delete_original_for(NotifyEvent::Duplicate) {
                    match api::delete_message(&client, &base, chat_id, message_id).await {
                        Ok(()) => tracing::debug!(message_id, "已删除重复消息的原消息"),
                        Err(err) => tracing::warn!(message_id, error = %err, "删除重复消息的原消息失败"),
                    }
                }
            }
            .instrument(tracing::info_span!("dedup_handle", chat_id, message_id)),
        );
        return false;
    }
    if resume {
        tracing::debug!("检测到中断残留，续传");
    }
    // 收到并占用任务：回执"已读取消息"（仅表示收到该消息，不代表已进入下载）；
    // 真正的"已添加下载"由 tasks.rs 的 spawn_task 在任务启动时回执。
    {
        let read_client = state.bot_api_client.clone();
        let read_base = state.config.base.clone();
        let read_name = meta.name.clone();
        let read_size = meta.file_size;
        tokio::spawn(async move {
            let sender = NotifySender {
                client: &read_client,
                base: &read_base,
                chat_id,
                reply_to: Some(message_id),
            };
            let payload = NotifyPayload { file_name: read_name, size_bytes: read_size, url: None, reason: None };
            if let Err(err) = notify::emit_notify(NotifyEvent::Read, &sender, &payload).await {
                tracing::warn!(error = %err, "发送已读取消息通知失败");
            }
        });
    }
    tasks::spawn_task(
        state.bot_api_client.clone(),
        state.resolver_client.clone(),
        state.config.clone(),
        state.resolver_store.snapshot(),
        state.health.clone(),
        state.coordinator.clone(),
        task,
        save_path,
        resume,
        chat_id,
    );
    true
}

// 异步发送一条状态回复并挂到原消息下。
// 需求：转发文件后立即给用户反馈（已添加/跳过重复/已完成），不用去翻日志。
// 思路：spawn 异步发送，不阻塞主循环；失败只记日志，不影响下载主流程。
fn spawn_status_reply(state: &AppState, chat_id: i64, message_id: i64, text: String, kind: StatusReplyKind) {
    let client = state.bot_api_client.clone();
    let base = state.config.base.clone();
    tokio::spawn(
        async move {
            if let Err(err) = api::send_ephemeral_status(&client, &base, chat_id, Some(message_id), &text, kind).await {
                tracing::warn!(error = %err, "发送状态回复失败");
            }
        }
        .instrument(tracing::info_span!("status_reply", chat_id, message_id)),
    );
}

// 处理 /switch 指令：解析动作、校验管理员、改状态、回 ephemeral 状态消息。
// 需求：仅管理员可 on/off 切换；查询不要求管理员（任何人可查当前状态）。
// 思路：on/off 先 getChatMember 校验发送者 status，再 set 原子落盘，
//       所有回复统一走 api::send_ephemeral_status（30 秒自毁）。
async fn handle_switch_command(
    client: &reqwest::Client,
    base: &str,
    switch_store: &switches::SwitchStore,
    msg: &Value,
    chat_id: i64,
    message_id: i64,
) -> anyhow::Result<()> {
    let text = msg.get("text").and_then(Value::as_str).unwrap_or("");
    let action = text.split_whitespace().nth(1).map(str::trim).unwrap_or("");

    // 查询：返回当前状态，默认关闭要在文案里点明。
    if action.is_empty() {
        let enabled = switch_store.is_on(chat_id);
        let reply = if enabled {
            "本群自动下载：开启"
        } else {
            "本群自动下载：关闭（默认）"
        };
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), reply, StatusReplyKind::SwitchCommand).await?;
        return Ok(());
    }
    if action != "on" && action != "off" {
        api::send_ephemeral_status(
            client,
            base,
            chat_id,
            Some(message_id),
            "用法：/switch on｜/switch off｜/switch（查询）",
            StatusReplyKind::SwitchCommand,
        )
        .await?;
        return Ok(());
    }

    // 切换：发送者身份从 message.from.id 取——chat_id 是群 id，不能当发送者。
    let Some(sender_id) = msg
        .get("from")
        .and_then(|user| user.get("id"))
        .and_then(Value::as_i64)
    else {
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), "无法识别发送者，切换失败", StatusReplyKind::SwitchCommand).await?;
        return Ok(());
    };
    let is_admin = is_chat_admin(client, base, chat_id, sender_id).await?;
    if !is_admin {
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), "仅群管理员可切换自动下载开关", StatusReplyKind::SwitchCommand).await?;
        return Ok(());
    }

    let enabled = action == "on";
    switch_store.set(chat_id, enabled)?;
    let reply = if enabled {
        "本群自动下载已开启"
    } else {
        "本群自动下载已关闭"
    };
    api::send_ephemeral_status(client, base, chat_id, Some(message_id), reply, StatusReplyKind::SwitchCommand).await?;
    Ok(())
}

// 调 Bot API getChatMember 校验发送者是否为群管理员或群主。
// 需求：发给 bot 的消息发送者 user_id 从 message.from.id 取；status 必须是
//       administrator 或 creator 才算管理员，普通 member 无切换权限。
// 思路：封装在 runtime 层而非 api.rs（后者由他人负责，避免越界改动）；
//       网络/解析失败按错误上抛，由调用方告警，不误判为管理员。
async fn is_chat_admin(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    user_id: i64,
) -> anyhow::Result<bool> {
    let url = format!("{}/getChatMember", base);
    let response = client
        .post(&url)
        .json(&json!({ "chat_id": chat_id, "user_id": user_id }))
        .send()
        .await?;
    let body = response.text().await?;
    let parsed: Value = serde_json::from_str(&body)?;
    if parsed.get("ok") != Some(&Value::Bool(true)) {
        anyhow::bail!("getChatMember 返回错误: {}", body);
    }
    let status = parsed
        .get("result")
        .and_then(|result| result.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("");
    Ok(status == "administrator" || status == "creator")
}

// 处理 /dedup 指令：解析动作、校验管理员、手动清理或切换自动开关。
// 需求：仅管理员可操作；/dedup（无参）=手动清理一次，/dedup on|off=自动开关，status=查询。
// 思路：所有回复走 ephemeral（自毁）；手动清理取走 pending 后逐条删两类消息。
// 处理 /reload 指令：管理员校验 → 热重载解析站配置 → 回执结果。
// 需求：坏文件保留内存好配置并把好配置写回磁盘（删了重建），回执明确说明。
async fn handle_reload_command(
    client: &reqwest::Client,
    base: &str,
    resolver_store: &resolver_store::ResolverStore,
    msg: &Value,
    chat_id: i64,
    message_id: i64,
) -> anyhow::Result<()> {
    let Some(sender_id) = msg
        .get("from")
        .and_then(|user| user.get("id"))
        .and_then(Value::as_i64)
    else {
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), "无法识别发送者", StatusReplyKind::SwitchCommand).await?;
        return Ok(());
    };
    if !is_chat_admin(client, base, chat_id, sender_id).await? {
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), "仅群管理员可使用 /reload", StatusReplyKind::SwitchCommand).await?;
        return Ok(());
    }
    let reply = match resolver_store.reload() {
        resolver_store::ReloadOutcome::Ok(count) => format!("解析站配置已重载：{} 个站点", count),
        resolver_store::ReloadOutcome::FailedKeptPrevious(count) => {
            format!("解析站配置损坏：已保留原配置（{} 个站点）并重建文件", count)
        }
    };
    tracing::info!(chat_id, %reply, "/reload 完成");
    api::send_ephemeral_status(client, base, chat_id, Some(message_id), &reply, StatusReplyKind::SwitchCommand).await?;
    Ok(())
}

async fn handle_dedup_command(
    client: &reqwest::Client,
    base: &str,
    dedup_store: &dedup_store::DedupStore,
    msg: &Value,
    chat_id: i64,
    message_id: i64,
) -> anyhow::Result<()> {
    let text = msg.get("text").and_then(Value::as_str).unwrap_or("");
    let action = text.split_whitespace().nth(1).map(str::trim).unwrap_or("");

    // 发送者身份从 message.from.id 取；缺失则无法校验管理员。
    let Some(sender_id) = msg
        .get("from")
        .and_then(|user| user.get("id"))
        .and_then(Value::as_i64)
    else {
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), "无法识别发送者", StatusReplyKind::DedupNotice).await?;
        return Ok(());
    };
    if !is_chat_admin(client, base, chat_id, sender_id).await? {
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), "仅群管理员可使用 /dedup", StatusReplyKind::DedupNotice).await?;
        return Ok(());
    }

    // 查询：回当前自动开关状态（默认关）。
    if action == "status" {
        let enabled = dedup_store.is_auto(chat_id);
        let reply = if enabled {
            "自动去重：开启"
        } else {
            "自动去重：关闭（默认）"
        };
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), reply, StatusReplyKind::DedupNotice).await?;
        return Ok(());
    }

    // 自动开关：on/off 原子落盘。
    if action == "on" || action == "off" {
        let enabled = action == "on";
        dedup_store.set_auto(chat_id, enabled)?;
        let reply = if enabled {
            "自动去重已开启：检测到重复将直接删重复消息"
        } else {
            "自动去重已关闭：重复消息将对记入待清理清单"
        };
        api::send_ephemeral_status(client, base, chat_id, Some(message_id), reply, StatusReplyKind::DedupNotice).await?;
        return Ok(());
    }

    // 未知参数：回执用法，绝不执行清理（手误 /dedup onn 不应把消息删掉）。
    if !action.is_empty() && action != "status" && action != "on" && action != "off" {
        api::send_ephemeral_status(
            client,
            base,
            chat_id,
            Some(message_id),
            "用法：/dedup（清理一次） | /dedup on | /dedup off | /dedup status",
            StatusReplyKind::DedupNotice,
        )
        .await?;
        return Ok(());
    }

    // 无参数 /dedup（含 /dedup@bot）：手动清理一次。
    // 取快照（不预先清空）：逐条删除，成功（或本就不存在）才移除记录——重启/失败不丢待清理项。
    let pending: Vec<_> = dedup_store
        .pending_snapshot()
        .into_iter()
        .filter(|record| record.chat_id == chat_id)
        .collect();
    let cleaned = pending.len();
    for record in pending {
        // 未找到=已删，视为清理完成；其他失败保留记录下次再试。
        let dup_done = match api::delete_message(client, base, chat_id, record.dup_message_id).await {
            Ok(()) => true,
            Err(err) => {
                let text = format!("{:#}", err);
                if text.contains("message to delete not found") {
                    true
                } else {
                    tracing::warn!(message_id = record.dup_message_id, error = %text, "手动清理：删重复消息失败，保留记录");
                    false
                }
            }
        };
        // reply_message_id=0 表示当时静音没发回复，没有可清理的回复。
        if record.reply_message_id != 0 {
            let _ = api::delete_message(client, base, chat_id, record.reply_message_id).await;
        }
        if dup_done {
            if let Err(err) = dedup_store.remove_pending(chat_id, record.dup_message_id) {
                tracing::warn!(error = %err, "手动清理：移除待清理记录失败");
            }
        }
    }
    tracing::info!(cleaned, "手动清理完成");
    let reply = format!("已清理 {} 组重复", cleaned);
    api::send_ephemeral_status(client, base, chat_id, Some(message_id), &reply, StatusReplyKind::DedupNotice).await?;
    Ok(())
}
