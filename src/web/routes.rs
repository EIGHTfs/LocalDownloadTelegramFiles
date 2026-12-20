// 路由定义：5 个只读端点，全部挂在 Bearer token 中间件之后。
// 需求：第一版全只读；health 也要求 token（避免暴露运行时长等信息）。

use crate::web::auth::bearer_auth;
use crate::web::handlers;
use crate::web::state::WebState;
use axum::middleware::from_fn_with_state;
use axum::response::Html;
use axum::routing::{get, post};
use axum::Router;

// 单文件静态页：HTML/JS 用 include_str! 编译进二进制，零外部文件部署、零新增依赖。
// JS 拆成独立文件（不是内联 script）：满足安全审计的 script-unsafe-inline 规则，
// 同时由服务端托管在 /static/app.js，浏览器仍是一次请求拿全，部署不变。
const INDEX_HTML: &str = include_str!("../../web/static/index.html");
const APP_JS: &str = include_str!("../../web/static/app.js");

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn app_js() -> (
    [(axum::http::header::HeaderName, &'static str); 1],
    &'static str,
) {
    // 明确 text/javascript，避免浏览器因 MIME 拒绝执行模块/脚本。
    ([(axum::http::header::CONTENT_TYPE, "text/javascript; charset=utf-8")], APP_JS)
}

pub fn router(state: WebState, token: String) -> Router {
    let protected = Router::new()
        .route("/api/health", get(handlers::health))
        .route("/api/tasks", get(handlers::tasks))
        .route("/api/stats", get(handlers::stats))
        .route("/api/switches", get(handlers::switches))
        .route("/api/resolvers", get(handlers::resolvers))
        // 阶段2 写操作：WEB_TOKEN 即管理员，同一 Bearer 中间件保护。
        .route("/api/switch", post(handlers::set_switch))
        .route("/api/reload", post(handlers::reload_resolvers))
        .layer(from_fn_with_state(token, bearer_auth));
    // / 提供静态页；用 respond_early 无需额外依赖，Html 自带 text/html content-type。
    Router::new()
        .route("/", get(index))
        .route("/static/app.js", get(app_js))
        .merge(protected)
        .with_state(state)
}
