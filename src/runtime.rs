// 运行时模块：共享状态 + 启动恢复 + 长轮询主循环。
// 需求：把编排逻辑从 main.rs 拆出；主循环只负责收消息/过滤/派发，不碰下载细节。
// 思路：AppState 持 Arc 包装的共享组件；recover 扫描未完成 tasks 并发续传；
//       run_loop 用 offset 推进；/mychatid 在白名单之前（未授权群也能查 id），
//       /switch 在白名单之后、文件处理之前（只有白名单群能切换开关）。

use local_download_telegram_files::message_policy::StatusReplyKind;
use crate::tasks;
use local_download_telegram_files::{
    api, dedup, dedup_store, inbox, large_file, message, resolver_store, switches,
};
use local_download_telegram_files::dedup_store::PendingDedup;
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
    // 解析站/直链下载用直连 client（不走代理）。
    pub resolver_client: Arc<reqwest::Client>,
    pub config: Arc<Config>,
    pub coordinator: Arc<dedup::DownloadCoordinator>,
    pub health: Arc<large_file::ResolverHealth>,
    // 按群自动下载开关：默认关闭，白名单群需管理员 /switch on 才下载。
    pub switches: Arc<switches::SwitchStore>,
    // 消息收件箱：update 先落盘再推进 offset，崩溃/重启不丢消息。
    pub inbox: Arc<inbox::UpdateInbox>,
    // 去重状态：per-chat 自动去重开关 + 待清理的重复消息对，默认全关。
    pub dedup_store: Arc<dedup_store::DedupStore>,
    // 解析站配置：/reload 命令热重载，下载任务取最新快照。
    pub resolver_store: Arc<resolver_store::ResolverStore>,
}

impl AppState {
    // 构造共享状态。
    pub fn new(
        client: reqwest::Client,
        resolver_client: reqwest::Client,
        config: Config,
        resolver_store: resolver_store::ResolverStore,
        coordinator: dedup::DownloadCoordinator,
        health: large_file::ResolverHealth,
        switch_store: switches::SwitchStore,
        inbox: inbox::UpdateInbox,
        dedup_store: dedup_store::DedupStore,
    ) -> Self {
        Self {
            client: Arc::new(client),
            resolver_client: Arc::new(resolver_client),
            config: Arc::new(config),
            coordinator: Arc::new(coordinator),
            health: Arc::new(health),
            switches: Arc::new(switch_store),
            inbox: Arc::new(inbox),
            dedup_store: Arc::new(dedup_store),
            resolver_store: Arc::new(resolver_store),
        }
    }

    // 从配置构建运行时（含 HTTP 客户端与代理）。
    pub async fn from_config(config: Config) -> anyhow::Result<Self> {
        // 下载并发闸门按配置初始化（Bot API 与 curl 两个通道各自计数）。
        api::init_bot_api_download_gate(config.bot_api_download_concurrency);
        large_file::init_download_concurrency(config.curl_download_concurrency);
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
        // 解析站/直链下载走直连：Telegram 需要代理，但解析站经代理节点 IP 会被 Cloudflare
        // 拦成 403（实测免费节点全 403），本机直连解析站可用；.no_proxy() 同时屏蔽环境变量代理。
        let resolver_client = reqwest::Client::builder()
            .no_proxy()
            .timeout(config.client_timeout)
            .connect_timeout(config.client_connect_timeout)
            .build()
            .map_err(|err| anyhow::anyhow!("构建解析站直连客户端失败: {}", err))?;
        let coordinator = dedup::DownloadCoordinator::new(&config.download_dir);
        let health = large_file::ResolverHealth::default();
        // 解析站配置：启动时载入内存，之后由 /reload 命令热更新（不必重启）。
        let resolver_store = resolver_store::ResolverStore::new(None);
        // 全部运行状态统一存 download_dir/state.json（分节）：
        // tasks / inbox / dedup / switches / pending_deletes，不再各自单独文件。
        let switch_store = switches::SwitchStore::new(&config.download_dir);
        if let Err(err) = switch_store.load() {
            tracing::warn!(error = %err, "加载按群开关失败，按空表处理");
        }
        let inbox = inbox::UpdateInbox::load(&config.download_dir);
        let dedup_store = dedup_store::DedupStore::new(&config.download_dir);
        if let Err(err) = dedup_store.load() {
            tracing::warn!(error = %err, "加载去重状态失败，按空态处理");
        }
        Ok(Self::new(client, resolver_client, config, resolver_store, coordinator, health, switch_store, inbox, dedup_store))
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
            state.resolver_client.clone(),
            state.config.clone(),
            state.resolver_store.snapshot(),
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

// 启动恢复：自动去重群里上次崩溃/重启前未完成的"删重复消息"待办。
// 需求：自动去重的删除原本是 fire-and-forget spawn，重启会丢在途任务、重复消息留群里；
//       现在删除前先落 pending（dup_message_id + reply_message_id=0），启动时补删。
pub fn recover_dedup(state: &AppState) {
    let pending = state.dedup_store.pending_snapshot();
    let auto_records: Vec<_> = pending
        .into_iter()
        .filter(|record| state.dedup_store.is_auto(record.chat_id))
        .collect();
    if auto_records.is_empty() {
        return;
    }
    tracing::info!(count = auto_records.len(), "启动恢复：自动去重待清理记录");
    let client = state.client.clone();
    let base = state.config.base.clone();
    let store = state.dedup_store.clone();
    tokio::spawn(async move {
        for record in auto_records {
            let mut ok = true;
            if record.dup_message_id != 0 {
                match api::delete_message(&client, &base, record.chat_id, record.dup_message_id).await {
                    Ok(()) => tracing::info!(message_id = record.dup_message_id, "自动去重恢复：已删除重复文件消息"),
                    Err(err) => {
                        ok = false;
                        tracing::warn!(message_id = record.dup_message_id, error = %err, "自动去重恢复：删除重复文件消息失败");
                    }
                }
            }
            if record.reply_message_id != 0 {
                match api::delete_message(&client, &base, record.chat_id, record.reply_message_id).await {
                    Ok(()) => tracing::info!(message_id = record.reply_message_id, "自动去重恢复：已删除提示回复"),
                    Err(err) => tracing::warn!(message_id = record.reply_message_id, error = %err, "自动去重恢复：删除提示回复失败"),
                }
            }
            if ok {
                if let Err(err) = store.remove_pending(record.chat_id, record.dup_message_id) {
                    tracing::warn!(error = %err, "自动去重恢复：移除待清理记录失败");
                }
            }
        }
    });
}

// 后台重试 tick：不等 Telegram 新消息，周期扫描 pending 里"到期且锁失效"的任务重新投递。
// 需求：失败的任务（mark_failed 保留 pending + retry_at 退避）不能靠"下次转发/重启"才恢复；
//       独立的内部调度器保证没有新消息时也能继续重试。
pub fn spawn_retry_ticker(state: &AppState) {
    let client = state.client.clone();
    let resolver_client = state.resolver_client.clone();
    let config = state.config.clone();
    let resolver_store_for_ticker = state.resolver_store.clone();
    let health = state.health.clone();
    let coordinator = state.coordinator.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(30));
        loop {
            ticker.tick().await;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            let due = coordinator.due_retry_tasks(now);
            if due.is_empty() {
                continue;
            }
            tracing::info!(count = due.len(), "后台 tick：重新投递到期任务");
            for task in due {
                let (acquired, _) = coordinator.try_acquire(&task);
                if !acquired {
                    continue;
                }
                let save_path = std::path::PathBuf::from(&task.save_path);
                let chat_id = task.chat_id;
                tasks::spawn_task(
                    client.clone(),
                    resolver_client.clone(),
                    config.clone(),
                    resolver_store_for_ticker.snapshot(),
                    health.clone(),
                    coordinator.clone(),
                    task,
                    save_path,
                    true,
                    chat_id,
                );
            }
        }
    });
}

// 长轮询主循环：收 update → 先落盘 → 再推进 offset（向 Telegram 确认）→ 处理。
// 需求：Bot API 一旦确认（offset 推进）就不再返回该 update，先落盘再确认才能防丢；
//       重启后从上次 offset 继续拉取，并重放未处理完的 update。失败 3 秒重试，不退出进程。
pub async fn run_loop(state: AppState) {
    // 启动时注册官方命令清单（输入 / 显示用；命令本身仍按白名单/管理员鉴权）。
    if let Err(err) = api::register_bot_commands(&state.client, &state.config.base).await {
        tracing::warn!(error = %err, "注册 Telegram 命令清单失败（不影响命令实际处理）");
    }
    // 启动重放：上次进程落盘但没处理完的 update（崩溃/被杀场景）。
    replay_pending(&state);
    // getUpdates 失败日志去重：网络持续不通时只记首次失败，恢复时记一次成功，
    // 避免长断网期间每秒一条 WARN 把日志撑爆（完整 logs/ 目录仍逐条记录其它事件）。
    let mut poll_failed_logged = false;
    loop {
        let updates = match api::get_updates(
            &state.client,
            &state.config.base,
            state.inbox.offset(),
            state.config.poll_timeout,
        )
        .await
        {
            Ok(value) => {
                if poll_failed_logged {
                    tracing::info!("拉取更新已恢复");
                    poll_failed_logged = false;
                }
                value
            }
            Err(err) => {
                if !poll_failed_logged {
                    tracing::warn!(error = %format!("{:#}", err), "拉取更新失败，3 秒后重试（后续连续失败不再重复记录，恢复时记一次）");
                    poll_failed_logged = true;
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };
        let empty = Vec::new();
        let batch = updates.as_array().unwrap_or(&empty);
        // 先落盘（原子写成功才推进 offset）；失败不确认，下轮 getUpdates 重取同一批。
        if !batch.is_empty() {
            if !state.inbox.record(batch) {
                tracing::warn!("消息落盘失败，本轮不确认（下轮重试）");
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
            tracing::info!(count = batch.len(), offset = state.inbox.offset(), "收件箱落盘并推进 offset");
        }
        replay_pending(&state);
    }
}

// 处理收件箱里所有尚未处理的 update（按落盘顺序），逐条标记完成。
// 需求：处理后再标记 done；若处理中崩溃，重启会重放该 update（可能重复但不丢）。
fn replay_pending(state: &AppState) {
    let pending = state.inbox.pending();
    if !pending.is_empty() {
        tracing::info!(count = pending.len(), "开始处理收件箱 update");
    }
    for update in pending {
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

    // /help：回执命令清单（与启动时 setMyCommands 注册的内容一致）。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        if text.trim().split_whitespace().next().unwrap_or("").split('@').next().unwrap_or("") == "/help" {
            let help_text = "可用命令：\n/help 查看帮助\n/mychatid 查看当前聊天 ID\n/switch on|off|status 按群开关自动下载\n/dedup 去重清理；on|off|status 自动去重开关\n/reload 热重载解析站配置（管理员）";
            let client = state.client.clone();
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

    // /dedup 指令：仅白名单群可用，且必须在文件处理之前。
    // 需求：/dedup=手动清理一次，/dedup on|off=自动去重开关（默认关），status=查询。
    //       仅群管理员可操作；异步校验管理员后 spawn，同步主循环不等待。
    if let Some(text) = msg.get("text").and_then(|v| v.as_str()) {
        let first_token = text.split_whitespace().next().unwrap_or("");
        let command = first_token.split('@').next().unwrap_or("");
        if command == "/dedup" {
            let owned_msg = msg.clone();
            let client = state.client.clone();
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
            let client = state.client.clone();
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
        let reply_text = format!("⏭️ 文件已下载/处理中，跳过重复: {}", meta.name);
        let client = state.client.clone();
        let base = state.config.base.clone();
        let dedup_store = state.dedup_store.clone();
        let delete_after = state.config.delete_after;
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
                // 默认（自动关）：保持"跳过重复"回复常驻——用 send_status_with_id 直接发，
                //   拿到 message_id 记入 pending 供手动 /dedup 清理（既有可见行为不变）。
                // 策略 TTL=0 时沿用既有语义：该类型回复不发送（也不记 pending），
                //   但仍执行下面的 delete_after 逻辑（与原路径一致）。
                let skip_reply = local_download_telegram_files::message_policy::MessagePolicy::global()
                    .should_skip_status_reply(StatusReplyKind::SkippedDuplicate);
                if skip_reply {
                    tracing::info!("跳过重复回复按策略关闭，不发送、不记 pending");
                } else {
                    match api::send_status_with_id(&client, &base, chat_id, Some(message_id), &reply_text).await {
                        Ok(reply_message_id) => {
                            match dedup_store.add_pending(PendingDedup {
                                chat_id,
                                dup_message_id: message_id,
                                reply_message_id,
                            }) {
                                Ok(()) => tracing::info!(message_id, reply_message_id, "已记录待清理重复消息"),
                                Err(err) => tracing::warn!(error = %err, "记录待清理重复消息失败"),
                            }
                        }
                        Err(err) => tracing::warn!(error = %err, "发送跳过重复提示失败"),
                    }
                }
                // 跳过重复消息时是否删原消息：delete_after 总开关 + 策略 skipped_duplicate 决定。
                // 需求意图：默认 false 不改既有行为。
                if delete_after
                    && local_download_telegram_files::message_policy::MessagePolicy::global()
                        .delete_original(StatusReplyKind::SkippedDuplicate)
                {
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
    spawn_status_reply(state, chat_id, message_id, format!("📥 已读取消息: {}", meta.name), StatusReplyKind::Added);
    tasks::spawn_task(
        state.client.clone(),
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
        let _ = api::delete_message(client, base, chat_id, record.reply_message_id).await;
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
