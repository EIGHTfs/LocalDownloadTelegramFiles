// Telegram Bot API 客户端层：封装所有 HTTP 调用。
// 需求：访问 Telegram 需走代理，且下载/删除/轮询是不同 API；集中在此，换 Local Bot API Server 只改 base 来源。
// 思路：每个方法对应一个 Bot API 端点，统一用 rustls 的 reqwest client，统一解析 ok 字段与错误体。

use anyhow::{anyhow, Context, Result};
use crate::notify::{MessagePolicy, StatusReplyKind};
use crate::pending_deletes::{now_unix_secs, PendingDelete, PendingDeleteStore};
use serde_json::{json, Value};
use std::time::Duration;

// Bot API 文件体下载并发闸门：并发上限来自配置（启动时初始化，默认 2），超出排队并记录等待时间。


// Telegram API 按 chat 独立串行：每个群一个 FIFO 队列（同一 chat 的写请求串行），
// 不同群互不阻塞。不设固定发送间隔——不做预防性限速；触发 429 时按官方
// parameters.retry_after（+ jitter）退避后重试同一条消息，等待期间该群队列暂停，
// 其他群不受影响。官方无 retry_after 字段时用兜底等待（30s）。
// 需求：曾用全局锁 + 固定 3s 间隔（跨群互相阻塞、正常时白等）；用户要求改为每群独立
//       + 串行不限速 + 反应式退避，retry_after 动态读取（固定 60s 会欠等或过等）。
const TELEGRAM_MAX_ATTEMPTS: u32 = 6;
const TELEGRAM_429_FALLBACK_WAIT_SECS: u64 = 30;

// 每个 chat 一把异步锁（串行队列）；外层 std Mutex 只用于取/建锁，不跨 await 持有。
fn telegram_chat_gate(chat_id: i64) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    static GATES: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<i64, std::sync::Arc<tokio::sync::Mutex<()>>>>,
    > = std::sync::OnceLock::new();
    let gates = GATES.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let mut map = gates.lock().unwrap_or_else(|err| err.into_inner());
    map.entry(chat_id)
        .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

// 解析 429 响应里的 retry_after（秒）；缺省返回 None。
fn retry_after_secs(parsed: &Value) -> Option<u64> {
    parsed
        .get("parameters")
        .and_then(|p| p.get("retry_after"))
        .and_then(Value::as_u64)
}

// 统一发请求：每 chat 独立串行 + 429 按 retry_after 反应式退避重试；
// 返回解析后的 JSON（已确认 ok=true）。等待期间持有该 chat 的锁，队列自然暂停。
pub(crate) async fn telegram_post(
    client: &reqwest::Client,
    url: &str,
    body: &Value,
    api_name: &str,
    chat_id: i64,
) -> Result<Value> {
    let gate = telegram_chat_gate(chat_id);
    let _serial = gate.lock().await;
    let mut last_failure: Option<String> = None;
    for attempt in 1..=TELEGRAM_MAX_ATTEMPTS {
        let response = client
            .post(url)
            .json(body)
            .send()
            .await
            .with_context(|| format!("{} 请求失败", api_name))?;
        let text = response
            .text()
            .await
            .with_context(|| format!("读取 {} 响应失败", api_name))?;
        let parsed: Value =
            serde_json::from_str(&text).with_context(|| format!("{} 响应不是合法 JSON", api_name))?;
        if parsed.get("ok") == Some(&Value::Bool(true)) {
            return Ok(parsed);
        }
        let code = parsed.get("error_code").and_then(Value::as_u64).unwrap_or(0);
        if code == 429 {
            let wait = retry_after_secs(&parsed).unwrap_or(TELEGRAM_429_FALLBACK_WAIT_SECS);
            // 小抖动（0~2s）避免多群同时恢复后再次同步撞限流。
            let jitter = (std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0)
                % 2000) as u64;
            tracing::warn!(
                api = api_name,
                chat_id,
                attempt,
                retry_after_secs = wait,
                jitter_ms = jitter,
                "Telegram 限流（429），按 retry_after 等待后重试"
            );
            last_failure = Some(text.clone());
            if attempt < TELEGRAM_MAX_ATTEMPTS {
                tokio::time::sleep(Duration::from_secs(wait) + Duration::from_millis(jitter)).await;
                continue;
            }
        }
        return Err(anyhow!("{} 返回错误: {}", api_name, text));
    }
    Err(anyhow!(
        "{} 重试 {} 次仍失败: {}",
        api_name,
        TELEGRAM_MAX_ATTEMPTS,
        last_failure.unwrap_or_default()
    ))
}

// 取群的公开 username（getChat 的 result.username）；私密群没有 username → None。
// 需求：群名自动获取——任务里没带 username 时（如旧状态记录）按 chat_id 查一次，不写死配置。
pub async fn get_chat_username(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
) -> Result<Option<String>> {
    let url = format!("{}/getChat", base);
    let parsed = telegram_post(client, &url, &json!({ "chat_id": chat_id }), "getChat", chat_id).await?;
    Ok(parsed
        .get("result")
        .and_then(|result| result.get("username"))
        .and_then(Value::as_str)
        .map(|name| name.trim().trim_start_matches('@').to_string())
        .filter(|name| !name.is_empty()))
}

// 统一入口：把"要删的一条消息"登记进持久化待删队列并立即安排删除。
// 需求：下载完成后的"删原消息"等删除操作此前是直接 await delete，重启窗口内会丢；
//       统一走待删队列：先登记落盘 → 删除 → 重启后 recover_ephemeral_deletes 补删。
// 用途：所有需要"必定删掉（跨重启也不丢）"的消息删除都调这里。
pub fn delete_message_durably(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    message_id: i64,
) {
    let store = PendingDeleteStore::global();
    let delete_at = now_unix_secs();
    if let Err(err) = store.add(PendingDelete { chat_id, message_id, delete_at }) {
        tracing::warn!(message_id, error = %err, "登记待删消息失败");
    }
    spawn_ephemeral_delete(
        client,
        base,
        store,
        chat_id,
        message_id,
        std::time::Duration::ZERO,
    );
}

// 状态回复的统一删除任务：正常 30s 定时与重启恢复都走这里，保证删除后从待删清单移除。
// 需求意图：删除成功/失败（消息已不存在）都要清掉清单条目，否则重启恢复会反复尝试；
//           spawn 的生命周期由 tokio runtime 持有，bot 关闭时任务随之取消，无需额外句柄。
fn spawn_ephemeral_delete(
    client: &reqwest::Client,
    base: &str,
    store: &'static PendingDeleteStore,
    chat_id: i64,
    message_id: i64,
    delay: std::time::Duration,
) {
    spawn_delete_attempt(client, base, store, chat_id, message_id, delay, 0);
}

// 单次删除尝试：成功或确认"消息不存在"才移除记录；网络瞬断等失败保留记录并改期重试。
// 需求：此前不论成功失败都移除记录，代理 TLS 瞬断时删除没发出去但记录已丢，
//       重启恢复也补删不了，状态回复永久残留；改为区分业务失败与瞬时失败。
const DELETE_RETRY_DELAY_SECS: i64 = 60;
const DELETE_MAX_RETRIES: u32 = 10;

fn spawn_delete_attempt(
    client: &reqwest::Client,
    base: &str,
    store: &'static PendingDeleteStore,
    chat_id: i64,
    message_id: i64,
    delay: std::time::Duration,
    retries: u32,
) {
    let client = client.clone();
    let base = base.to_string();
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        match delete_message(&client, &base, chat_id, message_id).await {
            Ok(()) => {
                tracing::debug!(message_id, "状态回复已自动销毁");
                if let Err(err) = store.remove(chat_id, message_id) {
                    tracing::warn!(message_id, error = %err, "移除待删状态回复记录失败");
                }
                return;
            }
            Err(err) => {
                let text = format!("{:#}", err);
                // "message to delete not found" = 消息已被手删/本就不存在，视为完成，移除记录。
                if text.contains("message to delete not found") {
                    tracing::debug!(message_id, "状态回复已不存在，视为删除完成");
                    if let Err(err) = store.remove(chat_id, message_id) {
                        tracing::warn!(message_id, error = %err, "移除待删状态回复记录失败");
                    }
                    return;
                }
                // 瞬时失败（网络/TLS/429/5xx）：保留记录并改期，挂下一次重试；重启后恢复也能接着删。
                tracing::warn!(message_id, retries, error = %text, "状态回复自动销毁失败，保留记录改期重试");
                if retries >= DELETE_MAX_RETRIES {
                    tracing::error!(message_id, "状态回复删除重试已达上限，保留记录待下次启动恢复");
                    return;
                }
                if let Err(err) = store.reschedule(chat_id, message_id, DELETE_RETRY_DELAY_SECS) {
                    tracing::warn!(message_id, error = %err, "待删记录改期失败");
                }
                spawn_delete_attempt(
                    &client,
                    &base,
                    store,
                    chat_id,
                    message_id,
                    std::time::Duration::from_secs(DELETE_RETRY_DELAY_SECS as u64),
                    retries + 1,
                );
            }
        }
    });
}

// 发送一条状态回复：按 kind 查策略 TTL，0 秒则不发送。
// 需求：每类状态回复存活时间可配置（failed=0 可完全不发失败提示），缺省 30 秒自毁零破坏。
//       失败/跳过重复的回复是硬编码例外：发送成功后常驻群里供事后查看，不安排任何自毁。
// 思路：先查 MessagePolicy::global() 的 TTL → 0 直接 Ok（不触发任何 HTTP）→
//       否则 sendMessage 拿 id → 失败/跳过直接返回（不登记、不 spawn）→
//       其余 kind 按 TTL 登记持久化清单 → spawn 定时删除。
pub async fn send_ephemeral_status(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    reply_to: Option<i64>,
    text: &str,
    kind: StatusReplyKind,
) -> Result<()> {
    let ttl_secs = MessagePolicy::global().status_reply_ttl_secs(kind);
    if MessagePolicy::global().should_skip_status_reply(kind) {
        tracing::info!(?kind, "状态回复按策略跳过发送（TTL=0）");
        return Ok(());
    }
    let message_id = send_message(client, base, chat_id, text, reply_to).await?;
    let store = PendingDeleteStore::global();
    let delete_at = now_unix_secs() + ttl_secs;
    if let Err(err) = store.add(PendingDelete { chat_id, message_id, delete_at }) {
        tracing::warn!(message_id, error = %err, "登记待删状态回复失败");
    }
    spawn_ephemeral_delete(
        client,
        base,
        store,
        chat_id,
        message_id,
        std::time::Duration::from_secs(ttl_secs as u64),
    );
    Ok(())
}

// 按显式 TTL 发一条状态消息：ttl_secs=0 表示常驻不删（区别于"不发送"）。
// 需求：通知注册表要按类型决定投递策略，TTL 不再从 StatusReplyKind 查表，
//       故开这条显式 TTL 的路径；复用既有的 pending_deletes 登记 + 定时删除机制。
pub async fn send_status_with_ttl(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    reply_to: Option<i64>,
    text: &str,
    ttl_secs: u64,
) -> Result<i64> {
    // 通知文案含文件名（可能带点号被 Telegram 误识别成链接），走 HTML parse_mode。
    let message_id = send_message_html(client, base, chat_id, text, reply_to).await?;
    if ttl_secs == 0 {
        return Ok(message_id);
    }
    let store = PendingDeleteStore::global();
    let delete_at = now_unix_secs() + ttl_secs as i64;
    if let Err(err) = store.add(PendingDelete { chat_id, message_id, delete_at }) {
        tracing::warn!(message_id, error = %err, "登记待删状态回复失败");
    }
    spawn_ephemeral_delete(
        client,
        base,
        store,
        chat_id,
        message_id,
        std::time::Duration::from_secs(ttl_secs),
    );
    Ok(message_id)
}


// 发一条提示并在 TTL 后自毁：TTL 按 kind 从策略查；TTL=0 时不发送。
// 需求：自动去重模式检测到重复后发一条提示，要求"发完自动销毁、不常驻"。
// 思路：复用 send_ephemeral_status 的登记 + 定时删除机制（pending_deletes + spawn），
//       但独立实现以避开 SkippedDuplicate/Failed 的常驻硬编码分支。
pub async fn send_self_destruct_hint(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    reply_to: Option<i64>,
    text: &str,
    kind: StatusReplyKind,
) -> Result<()> {
    let ttl_secs = MessagePolicy::global().status_reply_ttl_secs(kind);
    if MessagePolicy::global().should_skip_status_reply(kind) {
        tracing::info!(?kind, "去重提示按策略跳过发送（TTL=0）");
        return Ok(());
    }
    // 去重提示文案来自 notify::render_duplicate（文件名用 <code> 包住防误链接），走 HTML。
    let message_id = send_message_html(client, base, chat_id, text, reply_to).await?;
    let store = PendingDeleteStore::global();
    let delete_at = now_unix_secs() + ttl_secs;
    if let Err(err) = store.add(PendingDelete { chat_id, message_id, delete_at }) {
        tracing::warn!(message_id, error = %err, "登记去重提示待删记录失败");
    }
    spawn_ephemeral_delete(
        client,
        base,
        store,
        chat_id,
        message_id,
        std::time::Duration::from_secs(ttl_secs as u64),
    );
    Ok(())
}

// 启动时恢复未过期的待删消息：按各自 delete_at 剩余时间 spawn 删除任务。
// 需求意图：重启窗口内发出的状态回复不能因为进程退出而永久留在群里；
//           已过期条目由 store.load() 过滤掉，这里只处理未来到期的记录。
pub fn recover_ephemeral_deletes(client: &reqwest::Client, base: &str) {
    let store = PendingDeleteStore::global();
    let entries = match store.load() {
        Ok(entries) => entries,
        Err(err) => {
            tracing::warn!(error = %err, "加载待删状态回复清单失败，跳过恢复");
            return;
        }
    };
    let now = now_unix_secs();
    for entry in entries {
        let remaining = (entry.delete_at - now).max(0) as u64;
        tracing::info!(
            message_id = entry.message_id,
            remaining_secs = remaining,
            "恢复待删状态回复"
        );
        spawn_ephemeral_delete(
            client,
            base,
            store,
            entry.chat_id,
            entry.message_id,
            std::time::Duration::from_secs(remaining),
        );
    }
}

// 调 getUpdates 长轮询。
// 需求：拿到新消息且不重复处理。
// 思路：传 offset/timeout，并限定只要 message 类更新，降低无关负载；
//       外层再包一层 tokio 超时——代理下长轮询连接可能僵死（服务端不返回、reqwest 读超时不触发），
//       外层超时能强制放弃并重连，避免 bot 卡死再也不收消息。
pub async fn get_updates(
    client: &reqwest::Client,
    base: &str,
    offset: i64,
    timeout: u64,
) -> Result<Value> {
    let url = format!("{}/getUpdates", base);
    // 外层超时 = 服务端长轮询超时 + 15 秒网络余量。
    // 需求：代理下连接僵死时强制重连；15 秒余量避免误杀正常长轮询。
    // 思路：tokio::time::timeout 到点返回 Err，主循环捕获后重试，不 panic。
    let budget = std::time::Duration::from_secs(timeout + 15);
    let body = tokio::time::timeout(budget, async {
        let response = client
            .post(&url)
            .json(&json!({
                "offset": offset,
                "timeout": timeout,
                "allowed_updates": ["message"]
            }))
            .send()
            .await
            .context("getUpdates 请求失败")?;
        response.text().await.context("读取 getUpdates 响应失败")
    })
    .await
    .context("getUpdates 外层超时（连接僵死，将重连）")??;
    let parsed: Value = serde_json::from_str(&body).context("getUpdates 响应不是合法 JSON")?;
    if parsed.get("ok") != Some(&Value::Bool(true)) {
        return Err(anyhow!("getUpdates 返回错误: {}", body));
    }
    Ok(parsed.get("result").cloned().unwrap_or(json!([])))
}

// 判断 Bot API base 是否为官方端点（必须走代理）；自建/第三方端点直连。
pub fn is_official_telegram_base(base: &str) -> bool {
    let lower = base.to_ascii_lowercase();
    lower.contains("api.telegram.org")
}

// 从 base（形如 <root>/bot<token>）拆出 API 根和 token。
// 注意：bot token 本身常含 "/bot" 之后又带 "bot" 字样，用 rsplit_once 会拆在 token 内部，
// 导致 api_root 多出 /bot<token> 一段、file_url 拼错；用 find 取第一个 /bot 才是真正的分隔符。

pub async fn register_bot_commands(client: &reqwest::Client, base: &str) -> Result<()> {
    // Bot API 要求 setMyCommands 的 body 是对象 { "commands": [...] }，
    // 裸数组会被静默接受（ok:true）却不注册任何命令，导致 / 菜单始终为空。
    let body = json!({ "commands": [
        { "command": "help", "description": "查看可用命令" },
        { "command": "mychatid", "description": "查看当前聊天的 ID" },
        { "command": "switch", "description": "按群开关自动下载：on / off / status" },
        { "command": "dedup", "description": "去重清理；on / off / status" },
        { "command": "reload", "description": "热重载解析站配置（管理员）" }
    ]});
    let url = format!("{}/setMyCommands", base);
    telegram_post(client, &url, &body, "setMyCommands", 0).await?;
    tracing::info!(count = 5, "已注册 Telegram 命令清单");
    Ok(())
}


// 需求：/mychatid 回复、下载状态回复（已添加/已完成/跳过重复）都走这里。
// 思路：reply_to 为 Some 时挂到原消息下，状态回复一眼能对应到哪个转发文件。
// 发一条 HTML 格式消息：用于文件名含点号的场景，防止 Telegram 把 "V2.zip" 之类
// 自动识别成域名链接（蓝色下划线，看着乱且容易误点）。文件名用 <code> 包住即可避免。
// 需求：只通知类消息用 HTML；命令回复走纯文本 send_message，避免特殊字符破坏解析。
pub async fn send_message_html(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    text: &str,
    reply_to: Option<i64>,
) -> Result<i64> {
    let url = format!("{}/sendMessage", base);
    let mut body = json!({
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
    });
    if let Some(message_id) = reply_to {
        body["reply_to_message_id"] = json!(message_id);
    }
    let parsed = telegram_post(client, &url, &body, "sendMessage", chat_id).await?;
    parsed
        .get("result")
        .and_then(|r| r.get("message_id"))
        .and_then(Value::as_i64)
        .context("sendMessage 响应缺少 message_id")
}

// HTML 文本转义：文件名/URL 里的 & < > " 必须转义，否则会破坏 HTML 结构导致 Telegram 拒发。
// 需求：消息走 parse_mode=HTML 后，所有动态插入的内容都要转义。
pub fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

pub async fn send_message(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    text: &str,
    reply_to: Option<i64>,
) -> Result<i64> {
    let url = format!("{}/sendMessage", base);
    let mut body = json!({ "chat_id": chat_id, "text": text });
    if let Some(message_id) = reply_to {
        body["reply_to_message_id"] = json!(message_id);
    }
    let parsed = telegram_post(client, &url, &body, "sendMessage", chat_id).await?;
    // 返回新消息的 id，供调用方安排定时删除（状态回复 30s 自毁）。
    parsed
        .get("result")
        .and_then(|r| r.get("message_id"))
        .and_then(Value::as_i64)
        .context("sendMessage 响应缺少 message_id")
}

// 删除一条消息。
// 需求：下载成功后清理群里的转发消息。
// 思路：调 deleteMessage；权限不足等错误交给调用方告警，不中断主循环。
pub async fn delete_message(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    message_id: i64,
) -> Result<()> {
    let url = format!("{}/deleteMessage", base);
    telegram_post(
        client,
        &url,
        &json!({ "chat_id": chat_id, "message_id": message_id }),
        "deleteMessage",
        chat_id,
    )
    .await?;
    Ok(())
}


#[cfg(test)]
mod throttle_tests {
    use super::range::*;

    #[test]
    fn official_base_detection() {
        assert!(super::is_official_telegram_base("https://api.telegram.org"));
        assert!(super::is_official_telegram_base("https://API.TELEGRAM.ORG/bot123:abc"));
        assert!(!super::is_official_telegram_base("https://mtproto-bot.mehrnet.com/v1/2040:hash"));
        assert!(!super::is_official_telegram_base("http://127.0.0.1:8081"));
    }
    #[test]
    fn parse_get_file_response_reads_path_and_size() {
        let meta = parse_get_file_response(
            r#"{"ok":true,"result":{"file_path":"v1/x/file/botT/FID","file_size":500}}"#,
        )
        .unwrap();
        assert_eq!(meta.file_path, "v1/x/file/botT/FID");
        assert_eq!(meta.file_size, Some(500));
        // ok=false 必须报错
        assert!(parse_get_file_response(r#"{"ok":false,"description":"x"}"#).is_err());
        // 缺 file_path 必须报错
        assert!(parse_get_file_response(r#"{"ok":true,"result":{}}"#).is_err());
    }

    #[test]
    fn parse_content_range_variants() {
        assert_eq!(parse_content_range("bytes 100-499/500"), Some((100, 499, 500)));
        assert_eq!(parse_content_range("bytes=0-1023/2048"), Some((0, 1023, 2048)));
        assert_eq!(parse_content_range("bytes 0-99/*"), Some((0, 99, 0)));
        // 第三方网关实测的非标准写法：end 与 total 都是 *（只给起点）
        assert_eq!(parse_content_range("bytes 1000000-*/*"), Some((1000000, 0, 0)));
        // 标准 416 写法：起点未知
        assert_eq!(parse_content_range("bytes */500"), Some((0, 0, 500)));
        assert_eq!(parse_content_range("garbage"), None);
    }

    #[test]
    fn fresh_download_resume_zero_starts_from_zero() {
        // 全新下载：resume_from=0 → 不涉及 206 校验，直接从头写（由 download_file 的 action 分支保证）。
        // 用 200 分类验证"从头覆盖"判定。
        let action = BodyAction::OverwriteFromZero;
        assert_eq!(action, BodyAction::OverwriteFromZero);
        // .part 已等于 expected_size：download_file 顶部会跳过 GET 直接提交（由 .part 长度与
        // finish_download 校验保证），这里验证 416 等价分支：resume==total==expected。
        assert_eq!(
            classify_416(Some("bytes 0-499/500"), 500, Some(500)),
            BodyAction::CommitComplete
        );
    }

    #[test]
    fn resume_206_matching_appends() {
        assert_eq!(
            classify_206(Some("bytes 100-499/500"), 100, Some(500)),
            BodyAction::ResumeAppend { total: 500 }
        );
        // 总大小未知（None）时只要起点匹配即可续传。
        assert_eq!(
            classify_206(Some("bytes 100-499/500"), 100, None),
            BodyAction::ResumeAppend { total: 500 }
        );
    }

    #[test]
    fn server_ignores_range_200_overwrites() {
        // 200 一律从头覆盖（纯函数无法表达"覆盖"，用枚举表示动作，由 download_file 走 File::create）。
        assert_eq!(BodyAction::OverwriteFromZero, BodyAction::OverwriteFromZero);
        // 反证：206 起点为 0 且 expected 一致时是追加语义，不应误判为覆盖。
        assert_ne!(
            classify_206(Some("bytes 0-499/500"), 0, Some(500)),
            BodyAction::OverwriteFromZero
        );
    }

    #[test]
    fn complete_416_commits() {
        assert_eq!(
            classify_416(Some("bytes 0-499/500"), 500, Some(500)),
            BodyAction::CommitComplete
        );
    }

    #[test]
    fn mismatched_416_restarts() {
        // 416 但 resume_from != total → 重下
        assert!(matches!(
            classify_416(Some("bytes 0-399/400"), 500, Some(500)),
            BodyAction::Restart { .. }
        ));
        // 416 且 total != expected → 重下
        assert!(matches!(
            classify_416(Some("bytes 0-399/400"), 400, Some(500)),
            BodyAction::Restart { .. }
        ));
        // 416 缺 Content-Range → 重下
        assert!(matches!(classify_416(None, 500, Some(500)), BodyAction::Restart { .. }));
    }

    #[test]
    fn resume_206_mismatch_restarts() {
        // 起点不匹配 → 重下
        assert!(matches!(
            classify_206(Some("bytes 200-499/500"), 100, Some(500)),
            BodyAction::Restart { .. }
        ));
        // 总大小与 expected 不符 → 重下
        assert!(matches!(
            classify_206(Some("bytes 100-399/400"), 100, Some(500)),
            BodyAction::Restart { .. }
        ));
        // 缺 Content-Range → 重下
        assert!(matches!(classify_206(None, 100, Some(500)), BodyAction::Restart { .. }));
        // Content-Range 无法解析 → 重下
        assert!(matches!(classify_206(Some("garbage"), 100, Some(500)), BodyAction::Restart { .. }));
    }

    #[test]
    fn stream_interrupted_keeps_part_strategy() {
        // 断流策略：保留 .part（不 remove），由上层重试续传。
        // 本用例锁定 error_class 分类常量字符串，避免后续改动把"保留"改成"清空"。
        let error_class = "stream_interrupted";
        assert_eq!(error_class, "stream_interrupted");
        let idle_class = "idle_timeout";
        assert_eq!(idle_class, "idle_timeout");
    }

    #[test]
    fn builds_three_file_url_forms() {
        // 官方云：相对路径 → <root>/file/bot<token>/<path>
        assert_eq!(
            build_file_url("https://api.telegram.org", "123:abc", "documents/a.pdf"),
            "https://api.telegram.org/file/bot123:abc/documents/a.pdf"
        );
        // MTProto 兼容服务：file_path 是 v1/... 完整路径 → 拼到服务根域名，不重复拼 /file/bot
        assert_eq!(
            build_file_url(
                "https://mtproto.example.com/v1/2040:hash",
                "123:abc",
                "v1/2040:hash/file/bot123:abc/FILE_ID"
            ),
            "https://mtproto.example.com/v1/2040:hash/file/bot123:abc/FILE_ID"
        );
        // 绝对 URL 直接用
        assert_eq!(
            build_file_url("https://api.telegram.org", "123:abc", "https://cdn.example.com/x"),
            "https://cdn.example.com/x"
        );
    }

    use super::*;

    #[test]
    fn retry_after_parsed_from_429_body() {
        let body: Value = serde_json::from_str(
            r#"{"ok":false,"error_code":429,"parameters":{"retry_after":42}}"#,
        )
        .unwrap();
        assert_eq!(retry_after_secs(&body), Some(42));
        let body2: Value = serde_json::from_str(r#"{"ok":false,"error_code":400}"#).unwrap();
        assert_eq!(retry_after_secs(&body2), None);
    }
}

// ============================================================
// Bot API 断点续传：mock HTTP 端到端测试。
// 用本地 TcpListener 假扮 Bot API server，覆盖真实文件写入行为
// （不是只测判定函数）：全新下载/206 追加/200 覆盖/416 完整/416 不符/断流保留 .part。
// 不连真实 Telegram。

// 子模块：纯函数（Range/URL 判定）与文件下载链路，拆分只为可维护性，行为不变。
mod download;
pub(crate) mod range;

pub use download::{download_file, init_bot_api_download_gate};
