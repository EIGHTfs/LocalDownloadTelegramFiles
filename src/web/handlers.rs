// 只读 handlers：从内存 store + 磁盘 .part 文件拼出 DTO。
// 需求：第一版全只读，不触发任何写操作；进度靠扫 .part 当前大小（轮询时现算），
//       不引入 WebSocket，保持简单。

use crate::config::ResolverProtocol;
use crate::web::dto::{HealthView, ResolverView, StatsView, SwitchView, TaskView};
use crate::web::state::WebState;
use axum::extract::State;
use axum::Json;

pub async fn health(State(state): State<WebState>) -> Json<HealthView> {
    Json(HealthView {
        version: env!("CARGO_PKG_VERSION"),
        uptime_secs: state.started_at.elapsed().as_secs(),
    })
}

// 任务列表：pending 快照 + 扫 .part 算进度。
// file_id 不 expose（内部标识，前端用不到），只给显示名与状态。
pub async fn tasks(State(state): State<WebState>) -> Json<Vec<TaskView>> {
    let pending = state.coordinator.pending_tasks();
    let mut views = Vec::with_capacity(pending.len());
    for task in pending {
        let part_path = std::path::Path::new(&task.save_path).with_extension(
            std::path::Path::new(&task.save_path)
                .extension()
                .map(|ext| format!("{}.part", ext.to_string_lossy()))
                .unwrap_or_else(|| "part".to_string()),
        );
        let part_size = std::fs::metadata(&part_path).ok().map(|meta| meta.len());
        let progress_pct = match (part_size, task.size) {
            (Some(current), Some(total)) if total > 0 => {
                Some((current as f64 / total as f64 * 100.0).min(100.0))
            }
            _ => None,
        };
        let task_state = if task.retry_at > 0 {
            "retry"
        } else if part_size.is_some() {
            "downloading"
        } else {
            "pending"
        };
        views.push(TaskView {
            file_unique_id: task.file_unique_id,
            file_name: task.name,
            state: task_state.to_string(),
            size_bytes: task.size,
            progress_pct,
            source_chat_id: task.chat_id,
        });
    }
    Json(views)
}

// 统计：pending 数 + 从 state.json 的 tasks 分节数 done/failed。
pub async fn stats(State(state): State<WebState>) -> Json<StatsView> {
    let pending_count = state.coordinator.pending_tasks().len();
    // C3/C4：读新 key task:items，tag 从 state（新）或 status（旧）取，兼容迁移前后。
    // 保留字符串 "done"（旧格式）与对象 {"state":"done"}（新格式）两种，避免迁移窗口期计数归零。
    let statuses: std::collections::HashMap<String, serde_json::Value> =
        crate::storage::load_section(
            &state.config.download_dir.join("state.json"),
            crate::storage::KEY_TASKS,
        )
        .unwrap_or_default();
    let mut done_count = 0;
    let mut failed_count = 0;
    for status in statuses.values() {
        let label = match status {
            serde_json::Value::String(text) => text.as_str(),
            serde_json::Value::Object(map) => map
                .get("state")
                .or_else(|| map.get("status"))
                .and_then(|value| value.as_str())
                .unwrap_or(""),
            _ => "",
        };
        match label {
            "done" => done_count += 1,
            "failed" => failed_count += 1,
            _ => {}
        }
    }
    Json(StatsView {
        pending_count,
        done_count,
        failed_count,
    })
}

pub async fn switches(State(state): State<WebState>) -> Json<Vec<SwitchView>> {
    let mut values: Vec<SwitchView> = state
        .switches
        .all()
        .into_iter()
        .map(|(chat_id, enabled)| SwitchView { chat_id, enabled })
        .collect();
    values.sort_by_key(|item| item.chat_id);
    Json(values)
}

pub async fn resolvers(State(state): State<WebState>) -> Json<Vec<ResolverView>> {
    // 用真正的 store 快照：/reload 后 API 也能看到最新配置。
    let sites = state.resolver_store.snapshot();
    Json(
        sites
            .into_iter()
            .map(|site| {
                let protocol = match site.protocol {
                    ResolverProtocol::JsonSameHost => "json_same_host",
                    ResolverProtocol::FormToken => "form_token",
                };
                ResolverView {
                    priority: site.priority,
                    base: site.base,
                    protocol: protocol.to_string(),
                    interval_ms: site.interval_ms,
                }
            })
            .collect(),
    )
}

// ===== 阶段2 写操作（WEB_TOKEN 即管理员）=====

// 切换某群自动下载开关。
pub async fn set_switch(
    State(state): State<WebState>,
    axum::Json(request): axum::Json<crate::web::dto::SwitchWriteRequest>,
) -> axum::response::Result<axum::Json<crate::web::dto::SwitchWriteView>> {
    let enabled = crate::web::actions::set_switch(&state, request.chat_id, request.enabled)
        .map_err(|err| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("切换开关失败: {err}"),
            )
        })?;
    Ok(axum::Json(crate::web::dto::SwitchWriteView {
        chat_id: request.chat_id,
        enabled,
    }))
}

// 热重载解析站配置。
pub async fn reload_resolvers(
    State(state): State<WebState>,
) -> axum::Json<crate::web::dto::ReloadView> {
    let (sites, degraded) = crate::web::actions::reload_resolvers(&state);
    axum::Json(crate::web::dto::ReloadView { sites, degraded })
}
