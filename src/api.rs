// Telegram Bot API 客户端层：封装所有 HTTP 调用。
// 需求：访问 Telegram 需走代理，且下载/删除/轮询是不同 API；集中在此，换 Local Bot API Server 只改 base 来源。
// 思路：每个方法对应一个 Bot API 端点，统一用 rustls 的 reqwest client，统一解析 ok 字段与错误体。

use anyhow::{anyhow, Context, Result};
use crate::message_policy::{MessagePolicy, StatusReplyKind};
use crate::pending_deletes::{now_unix_secs, PendingDelete, PendingDeleteStore};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

// Bot API 文件体下载并发闸门：并发上限来自配置（启动时初始化，默认 2），超出排队并记录等待时间。
const BOT_API_DOWNLOAD_CONCURRENCY_DEFAULT: usize = 2;
static BOT_API_DOWNLOAD_GATE: std::sync::OnceLock<tokio::sync::Semaphore> =
    std::sync::OnceLock::new();

// 启动时按配置初始化并发闸门。
pub fn init_bot_api_download_gate(concurrency: usize) {
    let _ = BOT_API_DOWNLOAD_GATE.set(tokio::sync::Semaphore::new(concurrency.max(1)));
}

fn bot_api_download_gate() -> &'static tokio::sync::Semaphore {
    BOT_API_DOWNLOAD_GATE
        .get_or_init(|| tokio::sync::Semaphore::new(BOT_API_DOWNLOAD_CONCURRENCY_DEFAULT))
}
static ACTIVE_BOT_API_DOWNLOADS: AtomicUsize = AtomicUsize::new(0);
// 文件体流式读取的空闲超时：连续这么久没收到新字节就判死，避免死连接挂到总超时。
const FILE_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

// 活跃下载计数守卫：drop 时递减，保证异常路径也能还原计数。
struct ActiveDownloadGuard;
impl Drop for ActiveDownloadGuard {
    fn drop(&mut self) {
        ACTIVE_BOT_API_DOWNLOADS.fetch_sub(1, Ordering::Relaxed);
    }
}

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
async fn telegram_post(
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
    let client = client.clone();
    let base = base.to_string();
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        match delete_message(&client, &base, chat_id, message_id).await {
            Ok(()) => tracing::debug!(message_id, "状态回复已自动销毁"),
            Err(err) => tracing::warn!(message_id, error = %err, "状态回复自动销毁失败"),
        }
        // 不论成功失败都移除：消息已被用户手删时无需在重启后继续尝试。
        if let Err(err) = store.remove(chat_id, message_id) {
            tracing::warn!(message_id, error = %err, "移除待删状态回复记录失败");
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
    // 失败/跳过重复的回复保留供事后查看：硬编码常驻，不读配置、不登记待删、不 spawn 删除任务。
    // 需求意图：这两类回复是排查依据，用户要求留在群里；其余 kind 的 30s 自毁行为完全不变。
    if matches!(
        kind,
        StatusReplyKind::Failed | StatusReplyKind::SkippedDuplicate
    ) {
        return Ok(());
    }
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

// 发一条状态消息并把新消息 id 返回给调用方：不安排自毁，也不登记待删清单。
// 需求：去重功能需要拿到 bot 回复的 message_id 记入 pending 供 /dedup 手动清理；
//       既有 send_ephemeral_status 对 SkippedDuplicate 是常驻且丢弃 id，不能改它，
//       故另开这条"只发不管"的路径，由调用方决定消息后续命运。
pub async fn send_status_with_id(
    client: &reqwest::Client,
    base: &str,
    chat_id: i64,
    reply_to: Option<i64>,
    text: &str,
) -> Result<i64> {
    send_message(client, base, chat_id, text, reply_to).await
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
    let message_id = send_message(client, base, chat_id, text, reply_to).await?;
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

// 从 base（形如 <root>/bot<token>）拆出 API 根和 token。
// 注意：bot token 本身常含 "/bot" 之后又带 "bot" 字样，用 rsplit_once 会拆在 token 内部，
// 导致 api_root 多出 /bot<token> 一段、file_url 拼错；用 find 取第一个 /bot 才是真正的分隔符。
fn split_base(base: &str) -> (&str, &str) {
    match base.find("/bot") {
        Some(index) => (&base[..index], &base[index + 4..]),
        None => (base, ""),
    }
}

// 由 getFile 返回的 file_path 构造文件下载 URL（纯函数，便于测试）。
// 兼容三种形态：绝对 URL 直接用；v1/<id>:<hash>/... 完整路径拼到服务根域名；
// 其余相对路径按官方形态拼 <root>/file/bot<token>/<path>。
fn build_file_url(api_root: &str, token: &str, file_path: &str) -> String {
    let file_path = file_path.trim_start_matches('/');
    if file_path.starts_with("http://") || file_path.starts_with("https://") {
        return file_path.to_string();
    }
    if file_path.starts_with("v1/") {
        let host = api_root.split("/v1/").next().unwrap_or(api_root);
        return format!("{}/{}", host.trim_end_matches('/'), file_path);
    }
    format!("{}/file/bot{}/{}", api_root.trim_end_matches('/'), token, file_path)
}

// 下载单个文件：先 getFile 换 file_path，再从 file 端点取二进制落盘。
// 需求：Bot API 下载分两步；本地 Bot API Server 场景下 file 端点指向本地服务，可支持大文件。
// 思路：云端地址是 <root>/file/bot<token>/<file_path>，本地服务结构一致，仅 root 不同。
pub async fn download_file(
    client: &reqwest::Client,
    base: &str,
    file_id: &str,
    save_path: &std::path::Path,
    attempt: u32,
) -> Result<usize> {
    // getFile 只是取元数据（小 JSON），单独用短超时；与文件体下载的超时分开，
    // 这样日志/失败原因能区分"元数据慢"与"下载慢"。
    let url = format!("{}/getFile", base);
    let metadata_started = std::time::Instant::now();
    let response = client
        .post(&url)
        .timeout(std::time::Duration::from_secs(30))
        .json(&json!({ "file_id": file_id }))
        .send()
        .await
        .context("getFile 请求失败")?;
    let body = response.text().await.context("读取 getFile 响应失败")?;
    let parsed: Value = serde_json::from_str(&body).context("getFile 响应不是合法 JSON")?;
    if parsed.get("ok") != Some(&Value::Bool(true)) {
        return Err(anyhow!("getFile 返回错误: {}", body));
    }
    tracing::info!(
        file_id = %file_id,
        attempt,
        elapsed_ms = metadata_started.elapsed().as_millis() as u64,
        "getFile 元数据完成"
    );
    let file_path = parsed
        .get("result")
        .and_then(|r| r.get("file_path"))
        .and_then(Value::as_str)
        .context("getFile 响应缺少 file_path")?;

    let (api_root, token) = split_base(base);
    // file_path 兼容两种形态：
    //  - 官方云/本地 botapi：相对路径（如 documents/file_x），需拼 <root>/file/bot<token>/<path>；
    //  - MTProto 兼容服务（实测）：返回已含 v1/<id>:<hash>/file/bot<token>/... 的完整路径，
    //    直接拼到服务域名后即可，再拼一层会 404。
    let file_url = build_file_url(api_root, token, file_path);
    // 并发闸门：限制同时进行的文件体下载数，超出则排队（记录排队等待时间）。
    let queue_started = std::time::Instant::now();
    let _permit = bot_api_download_gate()
        .acquire()
        .await
        .map_err(|_| anyhow!("下载并发信号量已关闭"))?;
    let queue_wait_ms = queue_started.elapsed().as_millis() as u64;
    let active_downloads = ACTIVE_BOT_API_DOWNLOADS.fetch_add(1, Ordering::Relaxed) + 1;
    let _active_guard = ActiveDownloadGuard;

    // 文件体下载单独放宽总超时（全局 40s 对多任务并发/代理带宽紧张时不够）；
    // 另加流式空闲超时：连续 FILE_BODY_IDLE_TIMEOUT 没收到新字节就判死，不让死连接挂到 900s。
    let body_started = std::time::Instant::now();
    let mut response = client
        .get(&file_url)
        .timeout(Duration::from_secs(900))
        .send()
        .await
        .context("下载文件请求失败")?;
    let http_status = response.status();
    if !http_status.is_success() {
        return Err(anyhow!("下载文件返回 HTTP {}", http_status));
    }
    let mut buffer: Vec<u8> = Vec::new();
    loop {
        match tokio::time::timeout(FILE_BODY_IDLE_TIMEOUT, response.chunk()).await {
            Ok(Ok(Some(chunk))) => buffer.extend_from_slice(&chunk),
            Ok(Ok(None)) => break,
            Ok(Err(err)) => return Err(anyhow!(err).context("读取文件字节失败")),
            Err(_) => {
                return Err(anyhow!(
                    "读取文件字节失败：{}s 无新数据（空闲超时）",
                    FILE_BODY_IDLE_TIMEOUT.as_secs()
                ));
            }
        }
    }
    let elapsed_ms = body_started.elapsed().as_millis() as u64;
    let avg_kbps = if elapsed_ms > 0 {
        (buffer.len() as u64 * 1000 / elapsed_ms) / 1024
    } else {
        0
    };
    tracing::info!(
        file_id = %file_id,
        attempt,
        http_status = http_status.as_u16(),
        bytes_written = buffer.len(),
        elapsed_ms,
        avg_kbps,
        active_downloads,
        queue_wait_ms,
        "文件体下载完成"
    );
    std::fs::write(save_path, &buffer)
        .with_context(|| format!("写入文件失败: {:?}", save_path))?;
    Ok(buffer.len())
}

// 发送一条文本消息。
// 需求：/mychatid 回复、下载状态回复（已添加/已完成/跳过重复）都走这里。
// 思路：reply_to 为 Some 时挂到原消息下，状态回复一眼能对应到哪个转发文件。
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
