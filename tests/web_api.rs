// Web API 集成测试：起真实 HTTP server（随机端口），验证 token 认证与只读端点。
// 需求：认证是最大风险点（API 能看到所有下载文件路径），必须实测 401/200 行为，
//       不能只靠读代码。用真实 TcpListener + reqwest，零新增依赖。

use local_download_telegram_files::config::{Config, ResolverStore, SwitchStore};
use local_download_telegram_files::dedup::DownloadCoordinator;
use local_download_telegram_files::web::{self, WebState};
use std::sync::Arc;

// 构造一个最小 WebState：用临时目录，避免污染真实 downloads/config。
// Config 没有 Default（敏感配置必须显式加载），这里填一组测试安全值。
fn test_state() -> WebState {
    let dir = std::env::temp_dir().join(format!(
        "tg-dl-web-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("创建临时目录失败");
    let config = Arc::new(Config {
        base: "http://127.0.0.1:1".to_string(),
        poll_timeout: 1,
        download_dir: dir.clone(),
        delete_after: false,
        proxy_url: String::new(),
        client_timeout: std::time::Duration::from_secs(1),
        client_connect_timeout: std::time::Duration::from_secs(1),
        allowed_chats: Default::default(),
        group_by_source: false,
        dir_template: String::new(),
        bot_api_download_concurrency: 1,
        curl_download_concurrency: 1,
        bot_api_max_download_mb: 20,
        resolver_sites: Vec::new(),
    });
    let coordinator = Arc::new(DownloadCoordinator::new(&dir));
    let switches = Arc::new(SwitchStore::new(&dir));
    let resolver_store = Arc::new(ResolverStore::new(Some(dir)));
    WebState::from_app(config, coordinator, switches, resolver_store)
}

// 起一个绑定 127.0.0.1:0 的 server，返回 base url 与退出句柄。
async fn spawn_test_server(state: WebState, token: &str) -> (String, tokio::task::JoinHandle<()>) {
    let app = web::routes::router(state, token.to_string());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{}", addr), handle)
}

#[tokio::test]
async fn api_requires_bearer_token() {
    let (base, handle) = spawn_test_server(test_state(), "secret-token").await;
    let client = reqwest::Client::new();

    // 无 token → 401
    let resp = client.get(format!("{}/api/health", base)).send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 错误 token → 401
    let resp = client
        .get(format!("{}/api/health", base))
        .header("authorization", "Bearer wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 正确 token → 200 + JSON 含 version
    let resp = client
        .get(format!("{}/api/health", base))
        .header("authorization", "Bearer secret-token")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert!(body["uptime_secs"].is_u64());

    handle.abort();
}

#[tokio::test]
async fn index_page_is_public_and_contains_token_input() {
    let (base, handle) = spawn_test_server(test_state(), "t").await;
    let client = reqwest::Client::new();
    // 静态页不需要 token：无 header 也能打开（token 由页面 JS 输入）。
    let resp = client.get(format!("{}/", base)).send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body = resp.text().await.unwrap();
    assert!(body.contains("tokenInput"), "页面应含 token 输入框");
    assert!(body.contains("WEB_TOKEN"), "页面应说明 token 来源");
    assert!(body.contains("/static/app.js"), "页面应外链 app.js（非内联脚本）");
    // app.js 路由：JS 已拆分，含真实端点调用。
    let resp = client.get(format!("{}/static/app.js", base)).send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let js = resp.text().await.unwrap();
    assert!(js.contains("/api/tasks"), "app.js 应调用 tasks 端点");
    assert!(js.contains("Authorization"), "app.js 应带 Bearer token");
    handle.abort();
}

#[tokio::test]
async fn readonly_endpoints_return_valid_json() {
    let (base, handle) = spawn_test_server(test_state(), "t").await;
    let client = reqwest::Client::new();
    for endpoint in ["tasks", "switches", "resolvers"] {
        let resp = client
            .get(format!("{}/api/{}", base, endpoint))
            .header("authorization", "Bearer t")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "端点 {} 应返回 200", endpoint);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert!(body.is_array(), "端点 {} 应返回数组", endpoint);
    }
    // stats 是聚合对象，不是数组。
    let resp = client
        .get(format!("{}/api/stats", base))
        .header("authorization", "Bearer t")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(body["pending_count"].is_u64(), "stats 应含 pending_count");
    assert!(body["done_count"].is_u64(), "stats 应含 done_count");
    handle.abort();
}

// 回归测试：tasks 分节是混合类型（done 字符串 + downloading 对象），
// 用 HashMap<String,String> 读会整体失败导致 done 归零；这里验证混合类型仍能正确计数。
#[tokio::test]
async fn stats_counts_mixed_task_state_types() {
    let state = test_state();
    let state_path = state.download_dir.join("state.json");
    std::fs::write(
        &state_path,
        r#"{"task:items":{
            "UID_DONE_1":{"state":"done"},
            "UID_DONE_2":"done",
            "UID_FAILED":{"state":"failed"},
            "UID_PENDING":{"state":"downloading","name":"a.zip","size":1043}
        }}"#,
    )
    .expect("写 state.json 失败");

    let (base, handle) = spawn_test_server(state, "t").await;
    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{}/api/stats", base))
        .header("authorization", "Bearer t")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["done_count"], 2, "两个 done 字符串应计入");
    assert_eq!(body["failed_count"], 1, "failed 应计入");
    handle.abort();
}

// 阶段2：写端点需 token；switch/reload 正常变更并返回 JSON。
#[tokio::test]
async fn write_endpoints_require_token_and_work() {
    let state = test_state();
    let (base, handle) = spawn_test_server(state, "t").await;
    let client = reqwest::Client::new();

    // 无 token → 401
    let resp = client
        .post(format!("{}/api/switch", base))
        .json(&serde_json::json!({"chat_id": -100123, "enabled": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 带 token 切换开关 → 200，返回 enabled=true
    let resp = client
        .post(format!("{}/api/switch", base))
        .header("authorization", "Bearer t")
        .json(&serde_json::json!({"chat_id": -100123, "enabled": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["enabled"], true);
    assert_eq!(body["chat_id"], -100123);

    // 查询确认状态已变（switches 端点可见）
    let resp = client
        .get(format!("{}/api/switches", base))
        .header("authorization", "Bearer t")
        .send()
        .await
        .unwrap();
    let list: serde_json::Value = resp.json().await.unwrap();
    let found = list.as_array().unwrap().iter()
        .find(|item| item["chat_id"] == -100123).unwrap();
    assert_eq!(found["enabled"], true);

    // reload → 200，返回 sites/degraded
    let resp = client
        .post(format!("{}/api/reload", base))
        .header("authorization", "Bearer t")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(body["sites"].is_u64());
    assert!(body["degraded"].is_boolean());

    handle.abort();
}
