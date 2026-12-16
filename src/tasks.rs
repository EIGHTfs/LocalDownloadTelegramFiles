// 下载任务执行模块：并发 spawn + 下载 + 状态更新 + 删消息。
// 需求：下载可能很慢（解析站故障、大文件），必须不阻塞主循环；每个任务带
//       message_id/unique_id 的 tracing Span，日志能按任务过滤排查。
// 思路：tokio::spawn fire-and-forget；状态更新与删消息都在任务内完成；主循环只派发。

use local_download_telegram_files::notify::{self, NotifyEvent, NotifyPayload, NotifySender};
use local_download_telegram_files::{api, config::{Config, ResolverSite}, dedup, large_file};
use std::time::Duration;

// spawn 内原地重试次数：失败任务不立刻出队掉到 ticker 队尾，而是在本 task 内退避重试。
// 需求：失败任务继续占 task 槽（不占下载 permit），避免被新任务系统性挤到最后。
const INLINE_RETRY_ATTEMPTS: u32 = 2;
const INLINE_RETRY_DELAY: Duration = Duration::from_secs(10);
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::Instrument;

// 启动一个后台下载任务。
// 需求：单文件卡住不堵其它消息；Span 绑定 message_id/unique_id，任务内日志自动带上下文。
pub fn spawn_task(
    client: Arc<reqwest::Client>,
    resolver_client: Arc<reqwest::Client>,
    config: Arc<Config>,
    resolver_sites: Vec<ResolverSite>,
    health: Arc<large_file::ResolverHealth>,
    coordinator: Arc<dedup::DownloadCoordinator>,
    task: dedup::PendingTask,
    save_path: PathBuf,
    resume: bool,
    chat_id: i64,
) {
    let span = tracing::info_span!(
        "download_task",
        message_id = task.message_id,
        unique_id = %task.file_unique_id,
        file = %task.name,
        resume = resume
    );
    tokio::spawn(
        async move {
            tracing::info!(save_path = %save_path.display(), "下载任务开始");
            // 真正的"已添加下载"回执：任务已启动进入下载流程（此前的"已读取消息"只代表收到）。
            // spawn 发送，不阻塞下载开始（同一 chat 有节流，等待发送会拖慢任务启动）。
            let added_client = client.clone();
            let added_base = config.base.clone();
            let added_name = task.name.clone();
            let added_message_id = task.message_id;
            let added_size = task.size;
            tokio::spawn(async move {
                let sender = NotifySender {
                    client: &added_client,
                    base: &added_base,
                    chat_id,
                    reply_to: Some(added_message_id),
                };
                let payload = NotifyPayload { file_name: added_name, size_bytes: added_size, url: None, reason: None };
                if let Err(err) = notify::emit_notify(NotifyEvent::Queued, &sender, &payload).await {
                    tracing::warn!(error = %err, "发送已添加下载通知失败");
                }
            });
            let outcome = process_task(&client, &resolver_client, &config, &resolver_sites, &health, &coordinator, &task, &save_path, resume).await;
            // 下载成功后按注册表删原消息；失败时保留消息供用户重试。
            // 有公开链接的失败走 ManualLargeFile（发可点击链接），否则走 Failed。
            let (event, url, reason) = match &outcome {
                large_file::DownloadOutcome::Downloaded(_) => (NotifyEvent::Completed, None, None),
                large_file::DownloadOutcome::NeedsManual { url, reason } if url.is_some() => {
                    (NotifyEvent::ManualLargeFile, url.clone(), Some(reason.clone()))
                }
                large_file::DownloadOutcome::NeedsManual { reason, .. } => {
                    (NotifyEvent::Failed, None, Some(reason.clone()))
                }
            };
            let sender = NotifySender {
                client: &client,
                base: &config.base,
                chat_id,
                reply_to: Some(task.message_id),
            };
            let payload = NotifyPayload {
                file_name: task.name.clone(),
                size_bytes: task.size,
                url,
                reason,
            };
            if let Err(err) = notify::emit_notify(event, &sender, &payload).await {
                tracing::warn!(error = %err, "发送下载结果通知失败");
            }
            // delete_after 是总开关（DELETE_AFTER_DOWNLOAD），总开关开时再按注册表查是否删。
            // 删除语义与通知是否静音/延迟无关：completed 走 Batch 也不影响这里立即登记删除。
            let delete_allowed = notify::registry().delete_original_for(event);
            if config.delete_after && delete_allowed && coordinator.is_done(&task.file_unique_id) {
                // 走持久化待删队列：先登记→删除→重启后 recover 补删（此前直接 await，重启会丢）。
                api::delete_message_durably(&client, &config.base, chat_id, task.message_id);
                tracing::info!(message_id = task.message_id, "已登记删除原消息（持久化队列）");
            } else {
                tracing::debug!("保留消息（下载失败、策略不允许删除或配置为不删除）");
            }
        }
        .instrument(span),
    );
}

// 处理一个已占用下载权的任务：下载 → 更新状态。
// 需求：主循环与启动恢复共用同一逻辑；Err 只告警不让 bot 退出。
async fn process_task(
    client: &reqwest::Client,
    resolver_client: &reqwest::Client,
    config: &Config,
    resolver_sites: &[ResolverSite],
    health: &large_file::ResolverHealth,
    coordinator: &dedup::DownloadCoordinator,
    task: &dedup::PendingTask,
    save_path: &std::path::Path,
    resume: bool,
) -> large_file::DownloadOutcome {
    // 群名自动获取：任务里没带 username（如旧状态记录）时按 chat_id 用 getChat 查一次。
    let chat_username = match task.chat_username.clone() {
        Some(name) => name,
        None => match api::get_chat_username(client, &config.base, task.chat_id).await {
            Ok(Some(name)) => name,
            Ok(None) => {
                tracing::warn!(chat_id = task.chat_id, "群没有公开 username，无法拼 t.me 链接");
                String::new()
            }
            Err(err) => {
                tracing::warn!(error = %err, "getChat 取群 username 失败");
                String::new()
            }
        },
    };
    // 失败不出队：在本 task 内原地退避重试，重试期间保持锁（ticker 不会重复投递），
    // 每次失败都把 retry_at 落盘作崩溃兜底；退出时才释放锁交 ticker。
    let mut attempt = 0u32;
    let mut current_resume = resume;
    let outcome = loop {
        let result = large_file::download(
            client,
            resolver_client,
            &config.base,
            &task.file_id,
            &task.file_unique_id,
            task.message_id,
            task.size,
            config.bot_api_max_download_mb,
            &chat_username,
            resolver_sites,
            health,
            coordinator,
            &config.download_dir,
            save_path,
            current_resume,
        )
        .await;
        let failure_reason = match result {
            Ok(large_file::DownloadOutcome::Downloaded(size)) => {
                break large_file::DownloadOutcome::Downloaded(size)
            }
            Ok(large_file::DownloadOutcome::NeedsManual { url, reason }) => {
                // 已解析失败：保留 url/reason 供最后兜底
                (url, reason)
            }
            Err(err) => {
                tracing::error!(error = %err, "下载流程异常");
                (None, err.to_string())
            }
        };
        attempt += 1;
        if attempt > INLINE_RETRY_ATTEMPTS {
            // 重试耗尽：返回最后一次失败，由下面 mark_failed 释放锁交给 ticker。
            break large_file::DownloadOutcome::NeedsManual {
                url: failure_reason.0,
                reason: failure_reason.1,
            };
        }
        // 保持锁 + 落盘 retry_at 兜底；不释放锁 → ticker 不会重复投递。
        coordinator.set_retry_at(&task.file_unique_id, INLINE_RETRY_DELAY.as_secs() as i64);
        tracing::warn!(attempt, reason = %failure_reason.1, "下载失败，task 内原地重试（保持锁）");
        tokio::time::sleep(INLINE_RETRY_DELAY).await;
        // 重试时从 .part 断点续传（第一次可能不是 resume）。
        current_resume = true;
    };
    // 返回完整 outcome（而非 bool）：调用方要据 url 是否存在区分
    // "普通失败"与"有公开链接可手动下载"，两者发不同通知。
    match outcome {
        large_file::DownloadOutcome::Downloaded(size) => {
            tracing::info!(size_bytes = size, "下载完成");
            coordinator.mark_done(&task.file_unique_id);
            large_file::DownloadOutcome::Downloaded(size)
        }
        large_file::DownloadOutcome::NeedsManual { url, reason } => {
            tracing::warn!(reason = %reason, url = url.as_deref().unwrap_or(""), "下载失败，保留消息待手动处理");
            coordinator.mark_failed(&task.file_unique_id);
            large_file::DownloadOutcome::NeedsManual { url, reason }
        }
    }
}

// 从一条消息中提取 chat_id 和 message_id（白名单/命令处理需要）。
// 需求：主循环里多处要用这两个字段，收敛成纯函数便于测试。
pub fn message_identity(message: &Value) -> Option<(i64, i64)> {
    let chat_id = message
        .get("chat")?
        .get("id")?
        .as_i64()?;
    let message_id = message.get("message_id")?.as_i64()?;
    Some((chat_id, message_id))
}
