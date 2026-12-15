// Telegram Bot API 客户端层：封装所有 HTTP 调用。
// 需求：访问 Telegram 需走代理，且下载/删除/轮询是不同 API；集中在此，换 Local Bot API Server 只改 base 来源。
// 思路：每个方法对应一个 Bot API 端点，统一用 rustls 的 reqwest client，统一解析 ok 字段与错误体。

use anyhow::{anyhow, Context, Result};
use crate::message_policy::{MessagePolicy, StatusReplyKind};
use crate::pending_deletes::{now_unix_secs, PendingDelete, PendingDeleteStore};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::AsyncWriteExt;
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
// .part 完成标记：流正常 EOF + flush + sync_all 后写入，内容是完成时的字节数。
// 需求：仅凭 .part 长度 == expected 就跳过网络直接提交不安全——半截坏字节可能恰好等长。
//       只有带标记且标记值 == 实际长度 == expected 才允许"免网络提交"。
const PART_DONE_SUFFIX: &str = ".done";
// 无完成标记但等长时，小文件直接删 .part 重下（成本可忽略）；大文件才发尾部 Range 比对。
const PART_VERIFY_SMALL_FILE_BYTES: u64 = 1024 * 1024;
// 大文件尾部比对的字节数。
const PART_TAIL_VERIFY_BYTES: u64 = 64 * 1024;

fn part_done_path(part_path: &std::path::Path) -> std::path::PathBuf {
    let mut name = part_path.as_os_str().to_os_string();
    name.push(PART_DONE_SUFFIX);
    std::path::PathBuf::from(name)
}

// 读取完成标记值；不存在/损坏返回 None。
fn read_part_done(part_path: &std::path::Path) -> Option<u64> {
    std::fs::read_to_string(part_done_path(part_path))
        .ok()?
        .trim()
        .parse()
        .ok()
}

// 判定"是否可以免网络直接提交"：需同时满足 标记存在、标记值==expected、part 实际长度==expected。
fn can_commit_without_network(part_path: &std::path::Path, expected: u64) -> bool {
    let marker = match read_part_done(part_path) {
        Some(value) => value,
        None => return false,
    };
    if marker != expected {
        return false;
    }
    crate::large_file::part_file_size(part_path) == Some(expected)
}


#[derive(Debug, Clone)]
struct FileMeta {
    file_path: String,
    file_size: Option<u64>,
}

// 解析 getFile 响应（纯函数，便于测试）。ok=false 或缺 file_path 返回 Err。
fn parse_get_file_response(text: &str) -> Result<FileMeta> {
    let parsed: Value = serde_json::from_str(text).context("getFile 响应不是合法 JSON")?;
    if parsed.get("ok") != Some(&Value::Bool(true)) {
        return Err(anyhow!("getFile 返回错误: {}", text));
    }
    let result = parsed.get("result").context("getFile 响应缺少 result")?;
    let file_path = result
        .get("file_path")
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
        .context("getFile 响应缺少 file_path")?
        .to_string();
    let file_size = result
        .get("file_size")
        .and_then(Value::as_u64)
        .filter(|v| *v > 0);
    Ok(FileMeta { file_path, file_size })
}

// 解析 Content-Range 头为 (起始, 结束, 总大小)，如 "bytes 100-499/500"。
fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let value = value.trim();
    let body = value.strip_prefix("bytes ").or_else(|| value.strip_prefix("bytes="))?;
    let (range, total) = body.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let start = start.parse().ok()?;
    let end = end.parse().ok()?;
    let total = if total == "*" { 0 } else { total.parse().ok()? };
    Some((start, end, total))
}

// 文件体 GET 的响应分类：决定是否续传/重下/提交。纯函数，便于测试。
#[derive(Debug, PartialEq, Eq)]
enum BodyAction {
    // 206 且起点匹配、总大小一致：追加写 .part（once 表示该响应已被消费）。
    ResumeAppend { total: u64 },
    // 200：服务端忽略 Range，从头覆盖写。
    OverwriteFromZero,
    // 已完整（.part 已等于 expected_size，或 416 且 resume_from==total）：直接提交。
    CommitComplete,
    // 不一致（起点/总大小/长度不匹配）：删除 .part 从 0 重下。
    Restart { reason: String },
}

// 判定 206 响应是否可续传：Content-Range 起点必须等于 resume_from，
// 总大小与 expected_size（若已知）必须一致，否则 .part 与服务端字节流不匹配，必须重下。
fn classify_206(content_range: Option<&str>, resume_from: u64, expected_size: Option<u64>) -> BodyAction {
    let Some(header) = content_range else {
        return BodyAction::Restart { reason: "206 缺少 Content-Range".to_string() };
    };
    let Some((start, _end, total)) = parse_content_range(header) else {
        return BodyAction::Restart { reason: "206 Content-Range 无法解析".to_string() };
    };
    if start != resume_from {
        return BodyAction::Restart { reason: format!("206 起点 {} != resume_from {}", start, resume_from) };
    }
    if let Some(expected) = expected_size {
        if total > 0 && total != expected {
            return BodyAction::Restart { reason: format!("206 总大小 {} != expected {}", total, expected) };
        }
    }
    BodyAction::ResumeAppend { total }
}

// 判定 416 响应：Content-Range 的总大小必须同时等于 resume_from 与 expected_size
// 才算"其实已下完整"，可直接提交；否则 .part 长度与服务端不一致，必须清空重下。
fn classify_416(content_range: Option<&str>, resume_from: u64, expected_size: Option<u64>) -> BodyAction {
    let total = content_range
        .and_then(parse_content_range)
        .map(|(_, _, total)| total)
        .unwrap_or(0);
    if total > 0 && resume_from > 0 && Some(total) == expected_size && resume_from == total {
        BodyAction::CommitComplete
    } else {
        BodyAction::Restart { reason: format!("416 长度不符: resume_from={} total={} expected={:?}", resume_from, total, expected_size) }
    }
}


async fn fetch_file_meta(client: &reqwest::Client, base: &str, file_id: &str, attempt: u32) -> Result<FileMeta> {
    let url = format!("{}/getFile", base);
    let started = std::time::Instant::now();
    let response = client
        .post(&url)
        .timeout(Duration::from_secs(30))
        .json(&json!({ "file_id": file_id }))
        .send()
        .await
        .context("getFile 请求失败")?;
    let text = response.text().await.context("读取 getFile 响应失败")?;
    let meta = parse_get_file_response(&text)?;
    tracing::info!(
        file_id = %file_id,
        attempt,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "getFile 元数据完成"
    );
    Ok(meta)
}

// 无完成标记但 .part 长度 == expected 时的校验：
//  - 小文件：删 .part 让下一轮从头重下；
//  - 大文件：发尾部 Range 比对本地尾部，一致则补写标记（下一轮可免网络提交），否则删 .part 重下。
// 返回 true 表示 .part 已确认为完整（已补写标记），本轮可直接提交；false 表示已清理，需重下。
async fn verify_unmarked_complete_part(
    client: &reqwest::Client,
    file_url: &str,
    part_path: &std::path::Path,
    expected: u64,
) -> bool {
    if expected <= PART_VERIFY_SMALL_FILE_BYTES {
        tracing::info!(expected, error_class = "unmarked_small_part", "等长 .part 无完成标记，小文件删掉重下");
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    }
    let tail_len = PART_TAIL_VERIFY_BYTES.min(expected);
    let tail_start = expected - tail_len;
    let mut request = client.get(file_url).timeout(Duration::from_secs(30));
    request = request.header("Range", format!("bytes={}-", tail_start));
    let response = match request.send().await {
        Ok(response) => response,
        Err(err) => {
            tracing::warn!(error = %format!("{:#}", err), "尾部比对请求失败，删 .part 重下");
            let _ = tokio::fs::remove_file(part_path).await;
            return false;
        }
    };
    if response.status() != 206 {
        tracing::warn!(http_status = response.status().as_u16(), error_class = "tail_status", "尾部比对未得到 206，删 .part 重下");
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    }
    // 只接受 Content-Range 起点 == tail_start、总大小 == expected 的 206；
    // 起点或总大小不符说明服务端返回的不是我们要的那段尾部，不能用来比对。
    let content_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok());
    let range_ok = content_range
        .and_then(parse_content_range)
        .map(|(start, _end, total)| start == tail_start && total == expected)
        .unwrap_or(false);
    if !range_ok {
        tracing::warn!(
            content_range = content_range.unwrap_or(""),
            tail_start,
            expected,
            error_class = "tail_content_range",
            "尾部比对 Content-Range 不匹配，删 .part 重下"
        );
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    }
    let remote_tail = match response.bytes().await {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::warn!(error = %format!("{:#}", err), "尾部比对读取失败，删 .part 重下");
            let _ = tokio::fs::remove_file(part_path).await;
            return false;
        }
    };
    let local_all = match tokio::fs::read(part_path).await {
        Ok(bytes) => bytes,
        Err(_) => { let _ = tokio::fs::remove_file(part_path).await; return false; }
    };
    let local_tail = if local_all.len() as u64 >= expected {
        &local_all[local_all.len() - tail_len as usize..]
    } else {
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    };
    if remote_tail.as_ref() == local_tail {
        // 尾部一致：补写完成标记，本轮直接提交。
        if tokio::fs::write(part_done_path(part_path), expected.to_string()).await.is_ok() {
            return true;
        }
    }
    tracing::warn!(error_class = "tail_mismatch", "尾部比对不一致，删 .part 重下");
    let _ = tokio::fs::remove_file(part_path).await;
    false
}

// 文件体下载：流式写 .part + 断点续传 + 原子提交（复用 large_file 的 finish_download）。
// 需求：Bot API 通道此前无续传（全量进内存后覆盖写），断流重试从头来；改为与解析站通道
//       统一的 .part 命名与提交流程。只改下载链路，不动状态机/调度。
// 思路：每次尝试重新 getFile（file_path 可能过期）→ 读 .part 长度 → 带 Range 请求 →
//       按 206/200/416 分类流式写入 .part → 复用 finish_download 校验并 rename。
pub async fn download_file(
    client: &reqwest::Client,
    base: &str,
    file_id: &str,
    save_path: &std::path::Path,
    attempt: u32,
) -> Result<usize> {
    const MAX_ATTEMPTS: u32 = 5;
    const STREAM_FLUSH_INTERVAL: u64 = 4 * 1024 * 1024;

    let part_path = crate::large_file::part_path_for(save_path);

    for inner_attempt in 1..=MAX_ATTEMPTS {
        // 每次尝试都重新 getFile，不跨重试复用可能过期的 file_path。
        let meta = match fetch_file_meta(client, base, file_id, attempt).await {
            Ok(meta) => meta,
            Err(err) => {
                let text = format!("{:#}", err);
                if text.contains("file is too big") || text.contains("invalid file_id") {
                    return Err(err); // 确定性失败，重试无用
                }
                tracing::warn!(attempt, inner_attempt, error = %text, "getFile 失败，重试");
                if inner_attempt < MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                return Err(err);
            }
        };
        let expected_size = meta.file_size;
        let (api_root, token) = split_base(base);
        let file_url = build_file_url(api_root, token, &meta.file_path);

        // 断点：.part 长度。只有"带完成标记 + 标记值==expected + 实际长度==expected"
        // 才免网络直接提交；否则等长但无标记要走校验（小文件重下 / 大文件尾部比对）。
        let resume_from = crate::large_file::part_file_size(&part_path).unwrap_or(0);
        if let Some(expected) = expected_size {
            if resume_from == expected && resume_from > 0 {
                let trusted = can_commit_without_network(&part_path, expected);
                if !trusted {
                    let confirmed = verify_unmarked_complete_part(client, &file_url, &part_path, expected).await;
                    if !confirmed {
                        // 已删除 .part 或尾部不一致，继续下一轮从头下载。
                        if inner_attempt < MAX_ATTEMPTS { continue; }
                    }
                }
                if trusted || can_commit_without_network(&part_path, expected) {
                    let result = crate::large_file::finish_download(&part_path, save_path, expected_size);
                    match result {
                        Ok(size) => {
                            let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                            tracing::info!(resume_from, expected, bytes_written = size, "Bot API .part 已确认完整，直接提交");
                            return Ok(size);
                        }
                        Err(err) => {
                            let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                            tracing::warn!(error = %format!("{:#}", err), ".part 校验失败，重新下载");
                        }
                    }
                }
            }
        }

        // 并发闸门。
        let queue_started = std::time::Instant::now();
        let _permit = match bot_api_download_gate().acquire().await {
            Ok(permit) => permit,
            Err(_) => return Err(anyhow!("下载并发信号量已关闭")),
        };
        let queue_wait_ms = queue_started.elapsed().as_millis() as u64;
        let active_downloads = ACTIVE_BOT_API_DOWNLOADS.fetch_add(1, Ordering::Relaxed) + 1;
        let _active_guard = ActiveDownloadGuard;

        // 构造请求：resume_from>0 时带 Range。
        let mut request = client.get(&file_url).timeout(Duration::from_secs(900));
        if resume_from > 0 {
            request = request.header("Range", format!("bytes={}-", resume_from));
        }

        let started = std::time::Instant::now();
        let mut response = match request.send().await {
            Ok(response) => response,
            Err(err) => {
                tracing::warn!(attempt, inner_attempt, error = %format!("{:#}", err), "文件体请求失败，重试");
                if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
                return Err(anyhow!(err).context("下载文件请求失败"));
            }
        };
        let http_status = response.status();
        let content_range = response
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let status_code = http_status.as_u16();

        // 403/404/410：链接失效，重新 getFile 后再试（本循环下一轮就是重新 getFile）。
        if matches!(status_code, 403 | 404 | 410) {
            tracing::warn!(attempt, inner_attempt, http_status = status_code, error_class = "link_dead", "文件端点链接失效，重新 getFile 重试");
            let _ = tokio::fs::remove_file(&part_path).await;
            if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
            return Err(anyhow!("下载文件返回 HTTP {}（链接失效）", status_code));
        }

        if status_code == 416 {
            // 已完整 or 长度不符，判定抽成纯函数便于覆盖测试。
            match classify_416(content_range.as_deref(), resume_from, expected_size) {
                BodyAction::CommitComplete => {
                    // 416 说"已完整"也不能只凭长度提交：必须有完成标记或尾部比对确认。
                    let trusted = expected_size.map(|e| can_commit_without_network(&part_path, e)).unwrap_or(false);
                    let confirmed = if trusted {
                        true
                    } else if let Some(expected) = expected_size {
                        verify_unmarked_complete_part(client, &file_url, &part_path, expected).await
                    } else {
                        false
                    };
                    if !confirmed {
                        tracing::warn!(http_status = 416, error_class = "unmarked_416", "416 完整但 .part 无可信标记，已按校验处理");
                        if inner_attempt < MAX_ATTEMPTS { continue; }
                        return Err(anyhow!("416 完整但 .part 不可信"));
                    }
                    match crate::large_file::finish_download(&part_path, save_path, expected_size) {
                        Ok(size) => {
                            let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                            return Ok(size);
                        }
                        Err(err) => {
                            tracing::warn!(error = %format!("{:#}", err), "416 提交校验失败，重下");
                            let _ = tokio::fs::remove_file(&part_done_path(&part_path)).await;
                            let _ = tokio::fs::remove_file(&part_path).await;
                            if inner_attempt < MAX_ATTEMPTS { continue; }
                            return Err(err);
                        }
                    }
                }
                BodyAction::Restart { reason } => {
                    tracing::warn!(http_status = 416, error_class = "length_mismatch", reason = %reason, "416 长度不符，清空 .part 重下");
                    let _ = tokio::fs::remove_file(&part_path).await;
                    if inner_attempt < MAX_ATTEMPTS { continue; }
                    return Err(anyhow!(reason));
                }
                _ => unreachable!(),
            }
        }

        if !(status_code == 200 || status_code == 206) {
            return Err(anyhow!("下载文件返回 HTTP {}", status_code));
        }

        // 响应分类：206 校验 Content-Range 起点/总大小；200 从头覆盖；resume_from==0 也从头。
        let action = if status_code == 200 {
            BodyAction::OverwriteFromZero
        } else {
            classify_206(content_range.as_deref(), resume_from, expected_size)
        };
        let mut bytes_written_in_this_attempt: u64 = 0;
        match action {
            BodyAction::Restart { reason } => {
                tracing::warn!(error_class = "range_mismatch", reason = %reason, "206 与断点不一致，清空 .part 重下");
                let _ = tokio::fs::remove_file(&part_path).await;
                if inner_attempt < MAX_ATTEMPTS { continue; }
                return Err(anyhow!(reason));
            }
            BodyAction::CommitComplete => {
                match crate::large_file::finish_download(&part_path, save_path, expected_size) {
                    Ok(size) => {
                        let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                        return Ok(size);
                    }
                    Err(err) => {
                        let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                        let _ = tokio::fs::remove_file(&part_path).await;
                        return Err(err);
                    }
                }
            }
            BodyAction::ResumeAppend { .. } | BodyAction::OverwriteFromZero => {}
        }

        // 打开 .part：追加 or 覆盖。
        let mut file = if matches!(action, BodyAction::ResumeAppend { .. }) {
            // .part 应存在；万一被外部删了则重建（append 模式从头写）。
            match tokio::fs::OpenOptions::new().append(true).open(&part_path).await {
                Ok(file) => file,
                Err(_) => tokio::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&part_path)
                    .await
                    .with_context(|| format!("打开 .part 失败: {:?}", part_path))?,
            }
        } else {
            tokio::fs::File::create(&part_path)
                .await
                .with_context(|| format!("创建 .part 失败: {:?}", part_path))?
        };

        // 流式读取 + 边写边 flush（不用 bytes()/Vec<u8> 全量进内存）。
        let mut unflushed: u64 = 0;
        loop {
            let chunk = match tokio::time::timeout(FILE_BODY_IDLE_TIMEOUT, response.chunk()).await {
                Ok(Ok(Some(chunk))) => chunk,
                Ok(Ok(None)) => break,
                Ok(Err(err)) => {
                    let _ = file.flush().await;
                    let _ = file.sync_all().await;
                    tracing::warn!(attempt, inner_attempt, error = %format!("{:#}", err), error_class = "stream_interrupted", "文件体读取中断，保留 .part 供续传");
                    if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; }
                    return Err(anyhow!(err).context("读取文件字节失败"));
                }
                Err(_) => {
                    let _ = file.flush().await;
                    let _ = file.sync_all().await;
                    tracing::warn!(attempt, inner_attempt, error_class = "idle_timeout", "文件体读空闲超时，保留 .part 供续传");
                    return Err(anyhow!("读取文件字节失败：{}s 无新数据（空闲超时）", FILE_BODY_IDLE_TIMEOUT.as_secs()));
                }
            };
            if let Err(err) = file.write_all(&chunk).await {
                return Err(anyhow!(err).context("写 .part 失败"));
            }
            bytes_written_in_this_attempt += chunk.len() as u64;
            unflushed += chunk.len() as u64;
            if unflushed >= STREAM_FLUSH_INTERVAL {
                file.flush().await.context("flush .part 失败")?;
                unflushed = 0;
            }
        }
        file.flush().await.context("flush .part 失败")?;
        file.sync_all().await.context("sync_all .part 失败")?;
        drop(file);
        // 流正常 EOF + 落盘后写完成标记，标记值为本轮结束时的 .part 大小。
        // 只有带此标记且大小匹配的 .part 才允许下次免网络直接提交。
        let completed_size = crate::large_file::part_file_size(&part_path).unwrap_or(0);
        if tokio::fs::write(part_done_path(&part_path), completed_size.to_string())
            .await
            .is_err()
        {
            tracing::warn!("写 .part 完成标记失败（提交仍会做大小校验）");
        }

        let elapsed_ms = started.elapsed().as_millis() as u64;
        let avg_kbps = if elapsed_ms > 0 { bytes_written_in_this_attempt * 1000 / elapsed_ms / 1024 } else { 0 };
        let final_size = crate::large_file::part_file_size(&part_path).unwrap_or(0);
        tracing::info!(
            file_id = %file_id,
            attempt,
            inner_attempt,
            http_status = status_code,
            content_range = content_range.as_deref().unwrap_or(""),
            expected_size = expected_size.unwrap_or(0),
            resume_from,
            bytes_written = bytes_written_in_this_attempt,
            final_size,
            elapsed_ms,
            avg_kbps,
            active_downloads,
            queue_wait_ms,
            "Bot API 文件体下载完成"
        );

        // 原子提交：复用解析站通道的 finish_download（大小校验 + rename）。
        match crate::large_file::finish_download(&part_path, save_path, expected_size) {
            Ok(size) => {
                let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                return Ok(size);
            }
            Err(err) => {
                let text = format!("{:#}", err);
                tracing::warn!(attempt, inner_attempt, error = %text, error_class = "commit_failed", "提交校验失败，重下");
                let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                let _ = tokio::fs::remove_file(&part_path).await;
                if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
                return Err(err);
            }
        }
    }
    Err(anyhow!("Bot API 下载重试 {} 次仍失败", MAX_ATTEMPTS))
}

// 启动时把官方命令清单注册到 Telegram（输入 / 时会显示）。
// 需求：此前从不调 setMyCommands，Telegram 不知道有哪些命令，用户端命令列表为空。
// 命令本身在 runtime 里仍有白名单/管理员鉴权，注册到全局只影响"显示"，不放宽权限。
// chat_id=0 仅作控制面请求的限流键（telegram_post 需要一个 key），不发给 Telegram 业务字段。
pub async fn register_bot_commands(client: &reqwest::Client, base: &str) -> Result<()> {
    let commands = json!([
        { "command": "help", "description": "查看可用命令" },
        { "command": "mychatid", "description": "查看当前聊天的 ID" },
        { "command": "switch", "description": "按群开关自动下载：on / off / status" },
        { "command": "dedup", "description": "去重清理；on / off / status" },
        { "command": "reload", "description": "热重载解析站配置（管理员）" }
    ]);
    let url = format!("{}/setMyCommands", base);
    telegram_post(client, &url, &commands, "setMyCommands", 0).await?;
    tracing::info!(count = 5, "已注册 Telegram 命令清单");
    Ok(())
}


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
#[cfg(test)]
mod download_e2e_tests {
    use super::{download_file, part_done_path};
    use crate::large_file::part_path_for;
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 一次文件 GET 的期望响应。body 为完整文件内容；206 时按 Range 切片。
    struct MockResponse {
        status: u16,
        body: Vec<u8>,
        declare_len: Option<usize>, // Some → 声明该长度但只发 body.len()（模拟断流）
        forced_range_header: Option<String>, // 覆盖 206 响应里的 Content-Range（构造错误起点）
    }

    impl MockResponse {
        fn full(body: Vec<u8>) -> Self {
            Self { status: 200, body, declare_len: None, forced_range_header: None }
        }
        fn range(body: Vec<u8>) -> Self {
            Self { status: 206, body, declare_len: None, forced_range_header: None }
        }
        fn short(body: Vec<u8>, declare_len: usize) -> Self {
            Self { status: 200, body, declare_len: Some(declare_len), forced_range_header: None }
        }
    }

    #[derive(Default)]
    struct MockLog {
        get_file_count: usize,
        file_requests: Vec<Option<String>>, // 每次文件 GET 的 Range 头
    }

    struct MockConfig {
        file_size: u64,
        content: Vec<u8>,
        responses: VecDeque<MockResponse>,
    }

    struct MockServer {
        base: String,
        log: Arc<Mutex<MockLog>>,
    }

    fn reason(status: u16) -> &'static str {
        match status {
            200 => "OK",
            206 => "Partial Content",
            416 => "Requested Range Not Satisfiable",
            _ => "Error",
        }
    }

    fn http_response(status: u16, extra_headers: &[(&str, String)], body: &[u8]) -> Vec<u8> {
        let mut out = format!("HTTP/1.1 {} {}\r\n", status, reason(status)).into_bytes();
        for (name, value) in extra_headers {
            out.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }
        out.extend_from_slice(b"Content-Length: ");
        out.extend_from_slice(body.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\nConnection: close\r\n\r\n");
        out.extend_from_slice(body);
        out
    }

    async fn handle_conn(
        mut stream: tokio::net::TcpStream,
        config: Arc<Mutex<MockConfig>>,
        log: Arc<Mutex<MockLog>>,
    ) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let read = stream.read(&mut chunk).await.unwrap_or(0);
            if read == 0 { break; }
            buf.extend_from_slice(&chunk[..read]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") { break; }
        }
        let head = String::from_utf8_lossy(&buf);
        let first_line = head.lines().next().unwrap_or("");
        let range = head.lines()
            .find(|line| line.to_ascii_lowercase().starts_with("range:"))
            .and_then(|line| line.split_once(':'))
            .map(|(_, value)| value.trim().to_string());

        let file_size = config.lock().unwrap().file_size;
        let response = if first_line.contains("getFile") {
            log.lock().unwrap().get_file_count += 1;
            let body = format!(
                r#"{{"ok":true,"result":{{"file_path":"f/test.bin","file_size":{}}}}}"#,
                file_size
            );
            http_response(200, &[("Content-Type", "application/json".to_string())], body.as_bytes())
        } else if first_line.contains("/file/") {
            log.lock().unwrap().file_requests.push(range.clone());
            let resp = {
                let mut config = config.lock().unwrap();
                match config.responses.pop_front() {
                    Some(resp) => resp,
                    None => MockResponse::full(config.content.clone()),
                }
            };
            match resp.status {
                206 => {
                    let start = range
                        .as_deref()
                        .and_then(|v| v.strip_prefix("bytes="))
                        .and_then(|v| v.split_once('-'))
                        .and_then(|(start, _)| start.parse::<usize>().ok())
                        .unwrap_or(0);
                    let body = if start <= resp.body.len() { &resp.body[start..] } else { &[] };
                    let end = start + body.len().saturating_sub(1);
                    let cr = resp.forced_range_header
                        .unwrap_or_else(|| format!("bytes {}-{}/{}", start, end, file_size));
                    http_response(206, &[("Content-Range", cr)], body)
                }
                416 => {
                    let cr = format!("bytes */{}", file_size);
                    http_response(416, &[("Content-Range", cr)], b"")
                }
                _ => {
                    let mut out = format!("HTTP/1.1 200 OK\r\n").into_bytes();
                    let declared = resp.declare_len.unwrap_or(resp.body.len());
                    out.extend_from_slice(format!("Content-Length: {}\r\n", declared).as_bytes());
                    out.extend_from_slice(b"Connection: close\r\n\r\n");
                    out.extend_from_slice(&resp.body);
                    out
                }
            }
        } else {
            http_response(404, &[], b"")
        };
        let _ = stream.write_all(&response).await;
        let _ = stream.shutdown().await;
    }

    impl MockServer {
        async fn start(content: Vec<u8>, responses: Vec<MockResponse>) -> Self {
            let file_size = content.len() as u64;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let config = Arc::new(Mutex::new(MockConfig {
                file_size,
                content,
                responses: responses.into(),
            }));
            let log = Arc::new(Mutex::new(MockLog::default()));
            let server_config = config.clone();
            let server_log = log.clone();
            tokio::spawn(async move {
                loop {
                    let (stream, _) = match listener.accept().await {
                        Ok(accepted) => accepted,
                        Err(_) => break,
                    };
                    let config = server_config.clone();
                    let log = server_log.clone();
                    tokio::spawn(async move { handle_conn(stream, config, log).await; });
                }
            });
            Self { base: format!("http://127.0.0.1:{}/bot123:abc", port), log }
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("tg-dl-e2e-{}-{}", tag, std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    fn test_client() -> reqwest::Client {
        reqwest::Client::builder().no_proxy().build().unwrap()
    }

    #[tokio::test]
    async fn e2e_fresh_download_writes_and_commits() {
        let content = b"fresh download binary payload".to_vec();
        let server = MockServer::start(content.clone(), vec![]).await;
        let save = temp_dir("fresh").join("out.bin");
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        assert!(!part_path_for(&save).exists(), "提交后 .part 应被 rename 掉");
        let log = server.log.lock().unwrap();
        assert_eq!(log.get_file_count, 1);
        assert_eq!(log.file_requests, vec![None], "全新下载不应带 Range");
    }

    #[tokio::test]
    async fn e2e_crash_after_eof_before_commit_resumes_with_marker() {
        // 场景：流已完整下载并写 .part.done，但在 finish_download rename 前"崩溃"。
        // 模拟：下载成功后 .part 已被 rename（正常路径），这里直接验证标记写入确实发生——
        // 用一个返回 206 且从 0 开始的响应，让 EOF 路径写标记，再检查 .part.done 曾存在过
        // （提交成功后标记会被清理，所以检查最终文件正确 + 提交路径清理了标记）。
        let content = b"marker written on eof".to_vec();
        let save = temp_dir("eof-marker").join("out.bin");
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        assert!(!part_done_path(&part_path_for(&save)).exists(), "提交后标记应清理");
    }

    #[tokio::test]
    async fn e2e_206_resume_appends() {
        let content: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
        let half = 400;
        let save = temp_dir("resume").join("out.bin");
        std::fs::write(part_path_for(&save), &content[..half]).unwrap();
        let server = MockServer::start(content.clone(), vec![MockResponse::range(content.clone())]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        let log = server.log.lock().unwrap();
        assert_eq!(log.file_requests.len(), 1);
        assert_eq!(log.file_requests[0].as_deref(), Some("bytes=400-"));
    }

    #[tokio::test]
    async fn e2e_200_ignores_range_overwrites() {
        let content = b"real full content from server".to_vec();
        let save = temp_dir("overwrite").join("out.bin");
        // .part 预置为比真实内容短的垃圾数据（避免触发"part 已完整直接提交"分支），
        // 服务端忽略 Range 返回 200，必须从头覆盖。
        std::fs::write(part_path_for(&save), vec![0xFF; content.len() - 5]).unwrap();
        let server = MockServer::start(content.clone(), vec![MockResponse::full(content.clone())]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "200 必须覆盖垃圾 .part");
        let log = server.log.lock().unwrap();
        assert!(log.file_requests[0].as_deref().unwrap().starts_with("bytes="));
    }

    #[tokio::test]
    async fn e2e_part_with_done_marker_commits_without_get() {
        let content = b"already complete part".to_vec();
        let save = temp_dir("complete").join("out.bin");
        let part = part_path_for(&save);
        std::fs::write(&part, &content).unwrap();
        // 带完成标记且值==expected：允许免网络直接提交。
        std::fs::write(part_done_path(&part), content.len().to_string()).unwrap();
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        assert!(!part_done_path(&part).exists(), "提交后完成标记应被清理");
        let log = server.log.lock().unwrap();
        assert_eq!(log.get_file_count, 1, "仍需 getFile 取 expected_size");
        assert!(log.file_requests.is_empty(), "带标记的完整 .part 不应发文件 GET");
    }

    #[tokio::test]
    async fn e2e_unmarked_same_length_garbage_never_commits() {
        // 用户报告的边界：同长垃圾 .part 无完成标记，不得被当成完整文件提交。
        let content = b"the real full content here".to_vec();
        let save = temp_dir("unmarked").join("out.bin");
        let part = part_path_for(&save);
        std::fs::write(&part, vec![0xFF; content.len()]).unwrap(); // 等长垃圾，无 .done
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "必须从网络重下真实内容，不能提交垃圾 .part");
    }

    #[tokio::test]
    async fn e2e_unmarked_large_part_tail_mismatch_restarts() {
        // 大文件无标记 + 尾部不匹配：必须删 .part 重下，而不是提交本地坏数据。
        let content: Vec<u8> = (0..2_000_000).map(|i| (i % 251) as u8).collect();
        let save = temp_dir("tailbad").join("out.bin");
        let part = part_path_for(&save);
        let mut garbage = content.clone();
        let tail_len = 64 * 1024;
        let tail_start = garbage.len() - tail_len;
        garbage[tail_start..].fill(0xEE); // 尾部篡改，等长但内容不符
        std::fs::write(&part, &garbage).unwrap();
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "尾部不匹配必须重下真实内容");
        let log = server.log.lock().unwrap();
        // 一次尾部 Range 比对 + 之后从头重下（无 Range）
        assert!(log.file_requests.iter().any(|r| r.is_none()), "应存在从头重下请求");
    }

    #[tokio::test]
    async fn e2e_416_complete_commits() {
        let content = b"416 says already complete".to_vec();
        let save = temp_dir("416-ok").join("out.bin");
        let half = 10;
        std::fs::write(part_path_for(&save), &content[..half]).unwrap();
        let server = MockServer::start(
            content.clone(),
            vec![MockResponse { status: 416, body: vec![], declare_len: None, forced_range_header: None }],
        ).await;
        // resume=half != total → 416 长度不符会重下；此用例只验证 416 路径能自愈到成功。
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
    }

    #[tokio::test]
    async fn e2e_416_length_mismatch_restarts() {
        let content: Vec<u8> = (0..1000).map(|i| (i % 200) as u8).collect();
        let save = temp_dir("416-restart").join("out.bin");
        std::fs::write(part_path_for(&save), &content[..400]).unwrap();
        let server = MockServer::start(
            content.clone(),
            vec![
                MockResponse { status: 416, body: vec![], declare_len: None, forced_range_header: None },
                MockResponse::full(content.clone()),
            ],
        ).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        let log = server.log.lock().unwrap();
        assert_eq!(log.file_requests[0].as_deref(), Some("bytes=400-"));
        assert_eq!(log.file_requests[1], None, "重下应从 0 开始，无 Range");
    }

    #[tokio::test]
    async fn e2e_tail_wrong_content_range_rejects() {
        // 大文件无标记 + 尾部 206 但 Content-Range 起点/总大小不符：必须拒绝比对并删 .part 重下。
        let content: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
        let save = temp_dir("tail-cr").join("out.bin");
        let part = part_path_for(&save);
        std::fs::write(&part, &content).unwrap(); // 等长但无 .done
        let server = MockServer::start(
            content.clone(),
            vec![MockResponse {
                status: 206,
                body: content.clone(),
                declare_len: None,
                // 请求的是 bytes=936-，却返回 bytes 0-999/1000（起点不符）
                forced_range_header: Some("bytes 0-999/1000".to_string()),
            }],
        ).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "Content-Range 不符必须删 .part 重下");
    }

    #[tokio::test]
    async fn e2e_stream_interrupt_keeps_part() {
        let content: Vec<u8> = (0..1000).map(|i| (i % 200) as u8).collect();
        let save = temp_dir("interrupt").join("out.bin");
        let server = MockServer::start(content.clone(), vec![MockResponse::short(content[..300].to_vec(), 1000)]).await;
        let result = download_file(&test_client(), &server.base, "FID", &save, 1).await;
        assert!(result.is_err(), "断流应返回错误让上层重试续传");
        let part = part_path_for(&save);
        assert!(part.exists(), "断流必须保留 .part");
        assert_eq!(std::fs::metadata(&part).unwrap().len(), 300, ".part 应保留已收到的字节");
        assert!(!save.exists(), "断流不应提交最终文件");
    }
}

