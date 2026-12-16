use super::{handle_message, AppState};
use local_download_telegram_files::{
    api,
};
use std::time::Duration;



pub async fn run_loop(state: AppState) {
    // 启动时注册官方命令清单（输入 / 显示用；命令本身仍按白名单/管理员鉴权）。
    if let Err(err) = api::register_bot_commands(&state.bot_api_client, &state.config.base).await {
        tracing::warn!(error = %err, "注册 Telegram 命令清单失败（不影响命令实际处理）");
    }
    // 启动重放：上次进程落盘但没处理完的 update（崩溃/被杀场景）。
    replay_pending(&state);
    // getUpdates 失败日志去重：网络持续不通时只记首次失败，恢复时记一次成功，
    // 避免长断网期间每秒一条 WARN 把日志撑爆（完整 logs/ 目录仍逐条记录其它事件）。
    let mut poll_failed_logged = false;
    loop {
        let updates = match api::get_updates(
            &state.bot_api_client,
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
