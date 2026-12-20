// 只读 HTTP API：给网页/安卓端提供 bot 状态查询。第一版全只读，不触发任何写操作。
// 需求：项目当前是纯 Telegram 客户端，没有对外接口；网页/安卓端需要共享同一套状态视图。
// 设计：axum Router + Bearer token 中间件；WebState 从 AppState clone 需要的 Arc，零复制；
//       DTO 把内部状态转成显示结构，避免 expose 内部格式绑死客户端。

pub mod actions;
pub mod auth;
pub mod dto;
pub mod handlers;
pub mod routes;
pub mod state;

use anyhow::Result;
use std::net::SocketAddr;

pub use state::WebState;

// WEB_PORT / WEB_TOKEN 配置：token 必填，没配就不启动 server（安全默认）。
// 需求：API 能看到所有下载文件路径，裸奔风险极高；用长随机 token + 局域网绑定。
pub struct WebConfig {
    pub port: u16,
    pub token: String,
}

impl WebConfig {
    // 从环境变量读取；token 为空返回 None（调用方据此跳过启动）。
    // WEB_PORT 非法时回退默认 8080，不因此拒绝启动 bot 主流程。
    pub fn from_env() -> Option<Self> {
        let token = std::env::var("WEB_TOKEN").unwrap_or_default();
        if token.trim().is_empty() {
            return None;
        }
        let port = std::env::var("WEB_PORT")
            .ok()
            .and_then(|value| value.parse::<u16>().ok())
            .unwrap_or(8080);
        Some(Self { port, token })
    }
}

// 启动 HTTP server：绑定 0.0.0.0，token 校验由中间件负责。
// 与 Telegram run_loop 并行（tokio::spawn），server 挂了不影响 bot 主流程。
pub async fn serve(state: WebState, config: WebConfig) -> Result<()> {
    let app = routes::router(state, config.token);
    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(port = config.port, "Web API 已启动（Bearer token 鉴权；读 + switch/reload 写）");
    axum::serve(listener, app).await?;
    Ok(())
}

// 供 main.rs 用：spawn 一个后台任务跑 server（WebState 内部全是 Arc，clone 很轻）。
pub fn spawn(state: WebState, config: WebConfig) {
    tokio::spawn(async move {
        if let Err(err) = serve(state, config).await {
            tracing::error!(error = %err, "Web API 服务退出");
        }
    });
}
