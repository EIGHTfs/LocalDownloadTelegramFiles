// Bearer token 认证中间件：所有 /api/* 请求必须带 Authorization: Bearer <token>。
// 需求：API 能看到所有下载文件路径（含敏感内容），裸奔风险极高；token 未配置时
//       main.rs 根本不启动 server（安全默认），这里只负责校验。
// 实现：axum 0.8 的 middleware::from_fn + Extension 传 token。

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

// 标准 axum 中间件：第一个参数 State<String> 由 from_fn_with_state(token, ...) 注入。
pub async fn bearer_auth(
    State(expected): State<String>,
    request: Request,
    next: Next,
) -> Response {
    let authorized = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(|provided| constant_time_eq(provided, &expected))
        .unwrap_or(false);
    if authorized {
        next.run(request).await
    } else {
        (StatusCode::UNAUTHORIZED, "Unauthorized").into_response()
    }
}

// 简单常量时间比较：避免时序侧信道（长度不同直接 false，长度相同逐字节比较）。
fn constant_time_eq(provided: &str, expected: &str) -> bool {
    let provided = provided.as_bytes();
    let expected = expected.as_bytes();
    if provided.len() != expected.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in provided.iter().zip(expected.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_correctness() {
        assert!(constant_time_eq("abc", "abc"));
        assert!(!constant_time_eq("abc", "abd"));
        assert!(!constant_time_eq("abc", "abcd"));
        assert!(constant_time_eq("", ""));
    }
}
