// WebState：HTTP API 需要的共享状态。
// 需求：API 只读取状态，不重复实现业务逻辑；从 AppState clone 现有 Arc，零复制。
// 设计：不直接依赖整个 AppState（含 client 等 API 无关字段），只持有需要的 store 引用。

use crate::config::{Config, ResolverStore, SwitchStore};
use crate::dedup::DownloadCoordinator;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Clone)]
pub struct WebState {
    pub config: Arc<Config>,
    pub coordinator: Arc<DownloadCoordinator>,
    pub switches: Arc<SwitchStore>,
    // 用真正的 store（而非快照），/reload 后 API 也能看到最新配置。
    pub resolver_store: Arc<ResolverStore>,
    pub started_at: std::time::Instant,
    // 下载目录：扫 .part 算进度用
    pub download_dir: PathBuf,
}

impl WebState {
    // 从运行时 AppState 构造（main.rs 调用）。
    pub fn from_app(
        config: Arc<Config>,
        coordinator: Arc<DownloadCoordinator>,
        switches: Arc<SwitchStore>,
        resolver_store: Arc<ResolverStore>,
    ) -> Self {
        let download_dir = config.download_dir.clone();
        Self {
            config,
            coordinator,
            switches,
            resolver_store,
            started_at: std::time::Instant::now(),
            download_dir,
        }
    }
}
