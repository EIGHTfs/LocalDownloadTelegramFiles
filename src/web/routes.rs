// 路由定义：5 个只读端点，全部挂在 Bearer token 中间件之后。
// 需求：第一版全只读；health 也要求 token（避免暴露运行时长等信息）。

use crate::web::auth::bearer_auth;
use crate::web::handlers;
use crate::web::state::WebState;
use axum::middleware::from_fn_with_state;
use axum::routing::get;
use axum::Router;

pub fn router(state: WebState, token: String) -> Router {
    let protected = Router::new()
        .route("/api/health", get(handlers::health))
        .route("/api/tasks", get(handlers::tasks))
        .route("/api/stats", get(handlers::stats))
        .route("/api/switches", get(handlers::switches))
        .route("/api/resolvers", get(handlers::resolvers))
        .layer(from_fn_with_state(token, bearer_auth));
    Router::new().merge(protected).with_state(state)
}
