// 运行时模块：共享状态 + 启动恢复 + 长轮询主循环。
// 需求：把编排逻辑从 main.rs 拆出；主循环只负责收消息/过滤/派发，不碰下载细节。
// 思路：AppState 持 Arc 包装的共享组件；recover 扫描未完成 tasks 并发续传；
//       run_loop 用 offset 推进；/mychatid 在白名单之前（未授权群也能查 id），
//       /switch 在白名单之后、文件处理之前（只有白名单群能切换开关）。

use local_download_telegram_files::message_policy::StatusReplyKind;
use crate::tasks;
use local_download_telegram_files::{api, dedup, inbox, large_file, message, switches};
use local_download_telegram_files::config::Config;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing::Instrument;

// 共享运行时状态：供主循环与并发任务持有。
// 需求：tokio::spawn 要求 'static，故都用 Arc；内部 Mutex 保证线程安全。
pub struct AppState {
    pub client: Arc<reqwest::Client>,
    pub config: Arc<Config>,
    pub coordinator: Arc<dedup::DownloadCoordinator>,
    pub health: Arc<large_file::ResolverHealth>,
    // 按群自动下载开关：默认关闭，白名单群需管理员 /switch on 才下载。
    pub switches: Arc<switches::SwitchStore>,
    // 消息收件箱：update 先落盘再推进 offset，崩溃/重启不丢消息。
    pub inbox: Arc<inbox::UpdateInbox>,
}

impl AppState {
    // 构造共享状态。
    pub fn new(
        client: reqwest::Client,
        config: Config,
        coordinator: dedup::DownloadCoordinator,
        health: large_file::ResolverHealth,
        switch_store: switches::SwitchStore,
        inbox: inbox::UpdateInbox,
    ) -> Self {
        Self {
            client: Arc::new(client),
            config: Arc::new(config),
            coordinator: Arc::new(coordinator),
            health: Arc::new(health),
            switches: Arc::new(switch_store),
            inbox: Arc::new(inbox),
        }
    }

    // 从配置构建运行时（含 HTTP 客户端与代理）。
    pub async fn from_config(config: Config) -> anyhow::Result<Self> {
        let mut builder = reqwest::Client::builder()
            .timeout(config.client_timeout)
            .connect_timeout(config.client_connect_timeout);
        if !config.proxy_url.trim().is_empty() {
            let proxy = reqwest::Proxy::all(&config.proxy_url)
                .map_err(|err| anyhow::anyhow!("代理地址无效 {}: {}", config.proxy_url, err))?;
            builder = builder.proxy(proxy);
            tracing::info!(proxy = %config.proxy_url, "使用代理");
        }
        let client = builder
            .build()
            .map_err(|err| anyhow::anyhow!("构建 HTTP 客户端失败: {}", err))?;
        let coordinator = dedup::DownloadCoordinator::new(&config.download_dir);
        let health = large_file::ResolverHealth::default();
        // 开关状态文件放在配置目录（默认 ./config，可用 SWITCHES_CONFIG_DIR 覆盖）。
        // 需求：默认关闭，坏文件容错为空表，故 load 的 Err 只告警不阻断启动。
        let switch_config_dir = PathBuf::from(
            std::env::var("SWITCHES_CONFIG_DIR")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| "config".to_string()),
        );
        let switch_store = switches::SwitchStore::new(&switch_config_dir);
        if let Err(err) = switch_store.load() {
            tracing::warn!(error = %err, "加载按群开关失败，按空表处理");
        }
        let inbox = inbox::UpdateInbox::load(&config.download_dir);
        Ok(Self::new(client, config, coordinator, health, switch_store, inbox))
    }
}

// 启动恢复：扫描锁已失效的 downloading 任务，并发续传，不用用户重新转发。
// 需求：bot 重启后自己恢复未完成下载；状态损坏时扫 .part 告警。
pub fn recover(state: &AppState) {
    let recoverable = state.coordinator.recoverable_tasks();
    if !recoverable.is_empty() {
    tracing::info!(count = recoverable.len(), "检测到未完成下载任务，自动恢复");
    for task in recoverable {
        let span = tracing::info_span!("recover_task", unique_id = %task.file_unique_id);
        let _guard = span.enter();
        let (acquired, _) = state.coordinator.try_acquire(&task);
        if !acquired {
            tracing::debug!("恢复跳过（锁仍有效或已完成）");
            continue;
        }
        let save_path = PathBuf::from(&task.save_path);
        tracing::debug!(?save_path, "恢复下载任务");
        let recover_chat_id = task.chat_id; // 先取出（task 随后被 move 进 spawn_task）
        tasks::spawn_task(
            state.client.clone(),
            state.config.clone(),
            state.health.clone(),
            state.coordinator.clone(),
            task,
            save_path,
            true, // 恢复即续传
            recover_chat_id, // 恢复完成也按原群删消息/发状态回复；旧记录无 chat_id 则为 None
        );
    }
    }
    // .part 兜底告警：只对"没有任何 pending 状态记录"的半成品告警；
    // 有状态记录的 .part 是正常续传任务（刚才已恢复），不告警。
    let tracked: std::collections::HashSet<String> = state
        .coordinator
        .pending_save_paths()
        .into_iter()
        .map(|p| p.trim_start_matches("./").to_string())
        .collect();
    for part in dedup::scan_part_files(&state.config.download_dir) {
        let part_text = part.to_string_lossy().trim_start_matches("./").to_string();
        let base = part_text.strip_suffix(".part").unwrap_or(&part_text);
        if !tracked.contains(base) {
            tracing::warn!(?part, "发现无状态记录的半成品，需人工处理");
        }
    }
}

// 长轮询主循环：收 update → 先落盘 → 再推进 offset（向 Telegram 确认）→ 处理。
// 需求：Bot API 一旦确认（offset 推进）就不再返回该 update，先落盘再确认才能防丢；
//       重启后从上次 offset 继续拉取，并重放未处理完的 update。失败 3 秒重试，不退出进程。
pub async fn run_loop(state: AppState) {
    // 启动重放：上次进程落盘但没处理完的 update（崩溃/被杀场景）。
    replay_pending(&state);
    loop {
        let updates = match api::get_updates(
            &state.client,
            &state.config.base,
            state.inbox.offset(),
            state.config.poll_timeout,
        )
        .await
        {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(error = %format!("{:#}", err), "拉取更新失败，3 秒后重试");
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };
        let empty = Vec::new();
        let batch = updates.as_array().unwrap_or(&empty);
        // 先落盘（原子写成功才推进 offset）；失败不确认，下轮 getUpdates 重取同一批。
        if !batch.is_empty() && !state.inbox.record(batch) {
            tracing::warn!("消息落盘失败，本轮不确认（下轮重试）");
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        }
        replay_pending(&state);
    }
}

// 处理收件箱里所有尚未处理的 update（按落盘顺序），逐条标记完成。
// 需求：处理后再标记 done；若处理中崩溃，重启会重放该 update（可能重复但不丢）。
fn replay_pending(state: &AppState) {
    for update in state.inbox.pending() {
        let update_id = update
            .get("update_id")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if let Some(msg) = update.get("message") {
            handle_message(state, msg);
        }
        state.inbox.mark_done(update_id);
    }
}

// 处理单条消息：/mychatid → 白名单 → /switch → 开关判断 → 文件任务派发。
// 需求：/mychatid 在白名单之前（未授权群也能查 id）；/switch 在白名单之后
//       （只有白名单群能切换，避免乱拉 bot 的群改状态），且都先于文件处理。
//       返回是否派发了下载任务。
fn handle_message(state: &AppState, msg: &Value) -> bool {
    let Some((chat_id, message_id)) = tasks::message_identity(msg) else {
        return false;
    };

    // /mychatid 命令：回复当前 chat id，方便使用者把群加入白名单。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        if text.trim().starts_with("/mychatid") {
            let reply = format!("此群 chat_id: {}", chat_id);
            // 注意：命令回复是异步的，但这里句柄需要 tokio runtime；放在 spawn 里执行。
            let client = state.client.clone();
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

    // /switch 指令：仅白名单群可用，且必须在文件处理之前。
    // 需求：默认关闭——白名单群也要管理员 /switch on 才会下载。
    // 思路：指令需异步调 getChatMember 校验管理员，spawn 异步任务，同步主循环不等待。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        let first_token = text.split_whitespace().next().unwrap_or("");
        let command = first_token.split('@').next().unwrap_or("");
        if command == "/switch" {
            let owned_msg = msg.clone();
            let client = state.client.clone();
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

    let save_path = message::path_for_message(
        &state.config.download_dir,
        msg,
        &meta.name,
        &meta.file_unique_id,
        state.config.group_by_source,
        &state.config.dir_template,
    );
    let task = dedup::PendingTask {
        file_id: meta.file_id.clone(),
        file_unique_id: meta.file_unique_id.clone(),
        message_id,
        chat_id: Some(chat_id), // 记录来源群，恢复完成时据此删消息/发回复
        size: meta.file_size,   // 大小分流依据（Bot API 视角的文件大小）
        name: meta.name.clone(),
        save_path: save_path.to_string_lossy().to_string(),
    };
    let (acquired, resume) = state.coordinator.try_acquire(&task);
    if !acquired {
        tracing::debug!("跳过（已完成或正在下载中）");
        // 重复转发也给用户明确反馈：文件已下载/正在下载，无需重复处理。
        spawn_status_reply(state, chat_id, message_id, format!("⏭️ 文件已下载/处理中，跳过重复: {}", meta.name), StatusReplyKind::SkippedDuplicate);
        // 跳过重复消息时是否删原消息：delete_after 总开关 + 策略 skipped_duplicate 决定。
        // 需求意图：配置允许时避免重复消息留在群里；默认 false 不改既有行为。
        if state.config.delete_after
            && local_download_telegram_files::message_policy::MessagePolicy::global()
                .delete_original(StatusReplyKind::SkippedDuplicate)
        {
            let client = state.client.clone();
            let base = state.config.base.clone();
            tokio::spawn(async move {
                match api::delete_message(&client, &base, chat_id, message_id).await {
                    Ok(()) => tracing::debug!(message_id, "已删除重复消息的原消息"),
                    Err(err) => tracing::warn!(message_id, error = %err, "删除重复消息的原消息失败"),
                }
            });
        }
        return false;
    }
    if resume {
        tracing::debug!("检测到中断残留，续传");
    }
    // 新任务：先回执"已添加下载"，完成后 tasks.rs 会再回执"已完成/失败"。
    spawn_status_reply(state, chat_id, message_id, format!("📥 已添加下载: {}", meta.name), StatusReplyKind::Added);
    tasks::spawn_task(
        state.client.clone(),
        state.config.clone(),
        state.health.clone(),
        state.coordinator.clone(),
        task,
        save_path,
        resume,
        Some(chat_id),
    );
    true
}

// 异步发送一条状态回复并挂到原消息下。
// 需求：转发文件后立即给用户反馈（已添加/跳过重复/已完成），不用去翻日志。
// 思路：spawn 异步发送，不阻塞主循环；失败只记日志，不影响下载主流程。
fn spawn_status_reply(state: &AppState, chat_id: i64, message_id: i64, text: String, kind: StatusReplyKind) {
    let client = state.client.clone();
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
