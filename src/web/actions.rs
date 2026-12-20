// Web 阶段2 服务层：把"状态变更"从 Telegram 命令处理里抽出来，供 Web API 与命令共用。
// 需求：阶段1 只读；阶段2 开放 switch on/off + reload 两项写操作。
// 鉴权模型：WEB_TOKEN 即管理员（持有全局 token 可操作所有群开关/重载配置）——
//           Web 端没有 Telegram 用户身份，无法做群管理员校验，故由 WEB_TOKEN 承担全局权限。
// 设计：薄封装，只调 store 的 pub 方法；不直接发 Telegram 消息（那是命令层的事）。

use crate::config::ReloadOutcome;
use crate::web::state::WebState;

// 切换某群自动下载开关。返回切换后的状态。
pub fn set_switch(state: &WebState, chat_id: i64, enabled: bool) -> anyhow::Result<bool> {
    let changed = state.switches.set(chat_id, enabled)?;
    tracing::info!(chat_id, enabled, changed, "Web API 切换自动下载开关");
    Ok(enabled)
}

// 热重载解析站配置。返回站点数与是否降级（配置损坏时保留旧配置）。
pub fn reload_resolvers(state: &WebState) -> (usize, bool) {
    match state.resolver_store.reload() {
        ReloadOutcome::Ok(count) => {
            tracing::info!(count, "Web API 重载解析站配置成功");
            (count, false)
        }
        ReloadOutcome::FailedKeptPrevious(count) => {
            tracing::warn!(count, "Web API 重载解析站配置失败，保留旧配置");
            (count, true)
        }
    }
}
