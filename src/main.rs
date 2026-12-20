// tg-dl-bot 主程序：薄入口——初始化日志与共享状态，然后进入运行时主循环。
// 需求意图：把想保存的文件转发进自建群，bot 自动下载到本地；下载成功后按配置删除群里那条消息。
// 设计约束：各职责实现在 lib crate（src/lib.rs 暴露的模块），main 只做启动编排；
//          日志在 logging.rs、运行时/主循环在 runtime.rs、下载任务在 tasks.rs。

mod logging;
mod runtime;
mod tasks;

use anyhow::{Context, Result};
use local_download_telegram_files::api;
use local_download_telegram_files::config::Config;
use runtime::AppState;

// worker 线程数显式设为 6（3 核的 2 倍）：curl 已移到 spawn_blocking 独立线程池，
// 异步 worker 只跑解析/API 收发/定时删除；多留余量防止突发任务把 worker 占满。
#[tokio::main(worker_threads = 6)]
async fn main() -> Result<()> {
    // 日志 guard 必须存活到程序结束（无限循环内自然存活），否则后台写盘线程被关闭会丢日志。
    let _log_guard = logging::init_logging();
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "日志系统就绪");

    let config = Config::load()?;
    // 统一状态文件在 download_dir/state.json；先登记全局状态目录（pending_deletes 等无配置上下文的用到）。
    local_download_telegram_files::storage::set_state_dir(config.download_dir.clone());

    // 重启窗口内发出的状态回复不能永久留在群里：用配置里的 base + 一个轻量 reqwest client
    // 恢复未过期的定时删除（不引入新依赖，client 只用于启动恢复的删除任务）。
    // 恢复删除同样要走代理（与主 client 一致），否则直连 api.telegram.org 会失败、恢复形同虚设。
    let mut recover_builder = reqwest::Client::builder()
        .timeout(config.client_timeout)
        .connect_timeout(config.client_connect_timeout);
    if !config.proxy_url.trim().is_empty() {
        recover_builder = recover_builder
            .proxy(reqwest::Proxy::all(&config.proxy_url).context("恢复 client 代理地址无效")?);
    }
    let recover_client = recover_builder.build().context("构造待删消息恢复 client 失败")?;
    api::recover_ephemeral_deletes(&recover_client, &config.base);

    tracing::info!(
        download_dir = ?config.download_dir,
        delete_after = config.delete_after,
        whitelist_count = config.allowed_chats.len(),
        group_by_source = config.group_by_source,
        resolver_sites = config.resolver_sites.len(),
        "服务启动"
    );
    if config.allowed_chats.is_empty() {
        tracing::warn!("白名单为空，当前配置将拒绝处理所有群的文件消息");
    }

    let state = AppState::from_config(config).await?;
    tracing::info!(state_file = ?state.config.download_dir.join(".seen.json"), "下载协调器就绪");
    runtime::recover(&state);
    runtime::recover_dedup(&state);
    runtime::spawn_retry_ticker(&state);
    // 批量通知 flusher：周期检查窗口到期的聚合桶并合并发送（1s 间隔，窗口本身 8s）。
    local_download_telegram_files::notify::spawn_batch_flusher(
        state.bot_api_client.clone(),
        state.config.base.clone(),
        std::time::Duration::from_secs(1),
    );
    // 只读 Web API：WEB_TOKEN 配了才启动（安全默认，没配就跳过）。
    // 从 AppState clone 需要的 Arc，与 Telegram 主循环并行；server 挂了不影响 bot。
    if let Some(web_config) = local_download_telegram_files::web::WebConfig::from_env() {
        let web_state = local_download_telegram_files::web::WebState::from_app(
            state.config.clone(),
            state.coordinator.clone(),
            state.switches.clone(),
            state.resolver_store.clone(),
        );
        local_download_telegram_files::web::spawn(web_state, web_config);
    } else {
        tracing::info!("WEB_TOKEN 未配置，跳过只读 Web API（bot 主流程不受影响）");
    }

    runtime::run_loop(state).await;
    Ok(())
}
