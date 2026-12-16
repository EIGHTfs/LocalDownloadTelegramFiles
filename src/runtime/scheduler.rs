use super::AppState;
use crate::tasks;
use local_download_telegram_files::{
    api, dedup,
};
use std::path::PathBuf;
use std::time::Duration;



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
            state.bot_api_client.clone(),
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
    let client = state.bot_api_client.clone();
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
    spawn_retry_ticker_with_interval(state, Duration::from_secs(DEFAULT_RETRY_TICKER_INTERVAL_SECS));
}

const DEFAULT_RETRY_TICKER_INTERVAL_SECS: u64 = 5;

// 可指定 tick 间隔：生产走默认 5s，测试用短间隔验证恢复链路。
pub fn spawn_retry_ticker_with_interval(state: &AppState, interval: Duration) {
    let client = state.bot_api_client.clone();
    let resolver_client = state.resolver_client.clone();
    let config = state.config.clone();
    let resolver_store_for_ticker = state.resolver_store.clone();
    let health = state.health.clone();
    let coordinator = state.coordinator.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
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
