// 运行时模块：共享状态 + 启动恢复 + 长轮询主循环。
// 需求：把编排逻辑从 main.rs 拆出；主循环只负责收消息/过滤/派发，不碰下载细节。
// 思路：AppState 持 Arc 包装的共享组件；recover 扫描未完成 tasks 并发续传；
//       run_loop 用 offset 推进，命令处理在白名单之前（未授权群也能查自己的 id）。

use crate::tasks;
use local_download_telegram_files::{api, dedup, large_file, message};
use local_download_telegram_files::config::Config;
use serde_json::Value;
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
}

impl AppState {
    // 构造共享状态。
    pub fn new(
        client: reqwest::Client,
        config: Config,
        coordinator: dedup::DownloadCoordinator,
        health: large_file::ResolverHealth,
    ) -> Self {
        Self {
            client: Arc::new(client),
            config: Arc::new(config),
            coordinator: Arc::new(coordinator),
            health: Arc::new(health),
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
        Ok(Self::new(client, config, coordinator, health))
    }
}

// 启动恢复：扫描锁已失效的 downloading 任务，并发续传，不用用户重新转发。
// 需求：bot 重启后自己恢复未完成下载；状态损坏时扫 .part 告警。
pub fn recover(state: &AppState) {
    let recoverable = state.coordinator.recoverable_tasks();
    if recoverable.is_empty() {
        return;
    }
    tracing::info!(count = recoverable.len(), "检测到未完成下载任务，自动恢复");
    for task in recoverable {
        let span = tracing::info_span!("recover_task", unique_id = %task.file_unique_id);
        let _guard = span.enter();
        let (acquired, _) = state.coordinator.try_acquire(&task);
        if !acquired {
            tracing::info!("恢复跳过（锁仍有效或已完成）");
            continue;
        }
        let save_path = PathBuf::from(&task.save_path);
        tracing::info!(?save_path, "恢复下载任务");
        tasks::spawn_task(
            state.client.clone(),
            state.config.clone(),
            state.health.clone(),
            state.coordinator.clone(),
            task,
            save_path,
            true, // 恢复即续传
            None, // 恢复不删消息（消息可能还在群里）
        );
    }
    // .part 兜底告警：推不出 message_id，无法自动换站，提示人工处理。
    for part in dedup::scan_part_files(&state.config.download_dir) {
        tracing::warn!(?part, "发现无状态记录的半成品，需人工处理");
    }
}

// 长轮询主循环：offset 推进，处理命令/白名单/文件消息。
// 需求：单条下载并发执行，主循环不等待；失败 3 秒重试，不退出进程。
pub async fn run_loop(state: AppState) {
    let mut offset: i64 = 0;
    loop {
        let updates = match api::get_updates(
            &state.client,
            &state.config.base,
            offset,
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
        for update in updates.as_array().unwrap_or(&empty) {
            let update_id = update
                .get("update_id")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            if update_id >= offset {
                offset = update_id + 1;
            }
            let Some(msg) = update.get("message") else { continue };
            handle_message(&state, msg);
        }
    }
}

// 处理单条消息：命令 → 白名单 → 文件任务派发。
// 需求：命令先于白名单，未授权群也能查 id；返回是否派发了下载任务。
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
                    if let Err(err) = api::send_ephemeral_status(&client, &base, chat_id, None, &reply).await {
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
    let Some(meta) = message::extract_file_meta(msg) else {
        return false;
    };
    tracing::info!(
        file = %meta.name,
        unique_id = %meta.file_unique_id,
        size_hint = ?msg.get("document").and_then(|d| d.get("file_size")).and_then(|v| v.as_u64()).or_else(|| msg.get("video").and_then(|d| d.get("file_size")).and_then(|v| v.as_u64())),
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
        name: meta.name.clone(),
        save_path: save_path.to_string_lossy().to_string(),
    };
    let (acquired, resume) = state.coordinator.try_acquire(&task);
    if !acquired {
        tracing::info!("跳过（已完成或正在下载中）");
        // 重复转发也给用户明确反馈：文件已下载/正在下载，无需重复处理。
        spawn_status_reply(state, chat_id, message_id, format!("⏭️ 文件已下载/处理中，跳过重复: {}", meta.name));
        return false;
    }
    if resume {
        tracing::info!("检测到中断残留，续传");
    }
    // 新任务：先回执"已添加下载"，完成后 tasks.rs 会再回执"已完成/失败"。
    spawn_status_reply(state, chat_id, message_id, format!("📥 已添加下载: {}", meta.name));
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
fn spawn_status_reply(state: &AppState, chat_id: i64, message_id: i64, text: String) {
    let client = state.client.clone();
    let base = state.config.base.clone();
    tokio::spawn(
        async move {
            if let Err(err) = api::send_ephemeral_status(&client, &base, chat_id, Some(message_id), &text).await {
                tracing::warn!(error = %err, "发送状态回复失败");
            }
        }
        .instrument(tracing::info_span!("status_reply", chat_id, message_id)),
    );
}
