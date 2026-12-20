// DTO：内部状态 → 显示用 JSON 结构。
// 需求：不直接 expose state.json 内部格式（含脱敏前的 file_id 等），避免绑死客户端；
//       安卓端以后连同一 API，字段稳定是第一位的。
// 设计：所有字段用 serde Serialize，文件名已经过脱敏（内部 meta.name 是显示名）。

use serde::{Deserialize, Serialize};

// 阶段2 写操作请求体。
#[derive(Debug, Deserialize)]
pub struct SwitchWriteRequest {
    pub chat_id: i64,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct HealthView {
    pub version: &'static str,
    pub uptime_secs: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct TaskView {
    pub file_unique_id: String,
    pub file_name: String,
    // 状态：pending / downloading / retry。第一版只读，简化为两态。
    pub state: String,
    pub size_bytes: Option<u64>,
    // 下载进度 0..100；无法算（如重试中）时为 None。
    pub progress_pct: Option<f64>,
    pub source_chat_id: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StatsView {
    pub pending_count: usize,
    pub done_count: usize,
    pub failed_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SwitchView {
    pub chat_id: i64,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResolverView {
    pub priority: u8,
    pub base: String,
    pub protocol: String,
    pub interval_ms: u64,
}

// 统一错误响应。
#[derive(Debug, Serialize)]
pub struct ErrorView {
    pub error: String,
}

// 阶段2 写操作结果。
#[derive(Debug, Serialize)]
pub struct SwitchWriteView {
    pub chat_id: i64,
    pub enabled: bool,
}

#[derive(Debug, Serialize)]
pub struct ReloadView {
    pub sites: usize,
    pub degraded: bool,
}
