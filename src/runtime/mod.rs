use local_download_telegram_files::config::Config;
use local_download_telegram_files::{
    api, dedup, dedup_store, inbox, large_file, resolver_store, switches,
};
use std::sync::Arc;
// 运行时模块：共享状态 + 启动恢复 + 长轮询主循环。
// 需求：把编排逻辑从 main.rs 拆出；主循环只负责收消息/过滤/派发，不碰下载细节。
// 思路：AppState 持 Arc 包装的共享组件；recover 扫描未完成 tasks 并发续传；
//       run_loop 用 offset 推进；/mychatid 在白名单之前（未授权群也能查 id），
//       /switch 在白名单之后、文件处理之前（只有白名单群能切换开关）。


// 共享运行时状态：供主循环与并发任务持有。
// 需求：tokio::spawn 要求 'static，故都用 Arc；内部 Mutex 保证线程安全。
pub struct AppState {
    // Bot API 请求专用 client：官方端点走代理，自建/第三方端点直连（no_proxy）。
    pub bot_api_client: Arc<reqwest::Client>,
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
        bot_api_client: reqwest::Client,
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
            bot_api_client: Arc::new(bot_api_client),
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
        // Bot API 端点：官方 api.telegram.org 必须走代理；自建/第三方端点（如 MTProto 兼容网关）
        // 实测可直连且更稳（代理偶发 TLS EOF），优先直连。用 .no_proxy() 同时屏蔽环境变量代理。
        let bot_api_client = if api::is_official_telegram_base(&config.base) {
            let client = builder
                .build()
                .map_err(|err| anyhow::anyhow!("构建 HTTP 客户端失败: {}", err))?;
            tracing::info!("Bot API 使用代理 client（官方端点）");
            client
        } else {
            tracing::info!(base = %config.base, "Bot API 使用直连 client（自建/第三方端点）");
            reqwest::Client::builder()
                .no_proxy()
                .timeout(config.client_timeout)
                .connect_timeout(config.client_connect_timeout)
                .build()
                .map_err(|err| anyhow::anyhow!("构建 Bot API 直连客户端失败: {}", err))?
        };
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
        Ok(Self::new(bot_api_client, resolver_client, config, resolver_store, coordinator, health, switch_store, inbox, dedup_store))
    }
}

// 启动恢复：扫描锁已失效的 downloading 任务，并发续传，不用用户重新转发。
// 需求：bot 重启后自己恢复未完成下载；状态损坏时扫 .part 告警。

mod ingest;
mod scheduler;
mod sender;

pub use ingest::run_loop;
pub use scheduler::{recover, recover_dedup, spawn_retry_ticker};
// handle_message 由 ingest 调用（pub(crate) 跨子模块）
pub(crate) use sender::handle_message;
