// 通知注册表：每个能回复的消息类型自己声明「监听什么事件、怎么渲染、怎么投递」，
// 宿主按事件查表分发。业务代码只 emit_notify(event, payload)，不再判断发不发。
// 需求：此前「哪些发、哪些不发」散落在 StatusReplyKind 多处 match 与调用点判断里，
//       加一个通知类型要改 4 处；改成数据驱动的注册表后收成一处。
// 设计：单二进制、无动态加载，用静态函数指针表存定义 + 启动期建索引。
//       命令回复（/switch /dedup 等）是请求-响应，不进本表，继续走独立 Immediate+TTL 路径。

use anyhow::Result;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

// 命令回复策略（/switch、/dedup 等请求-响应）留在 policy 子模块，不进主注册表。
pub mod policy;
pub use policy::{
    DeleteOriginalPolicy, DeliveryConfig, MessagePolicy, NotifyOverride, StatusReplyKind,
    StatusReplyPolicy,
};

// 业务生命周期事件：注册表按它分发。
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum NotifyEvent {
    // 收到消息并占用任务（不代表开始下载）
    Read,
    // 任务真正启动进入下载
    Queued,
    // 下载完成
    Completed,
    // 下载失败，消息保留待重试
    Failed,
    // 解析站拿不到直链，但有公开消息链接可手动下载
    ManualLargeFile,
    // 检测到重复文件，跳过下载
    Duplicate,
}

// 投递策略：配置只覆盖这一层，文案属于代码逻辑不在配置里。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    // 不发 Telegram，只记结构化日志
    Silent,
    // 立即发；ttl_secs=0 表示常驻不删（区别于 Silent：发但不安排自毁）
    Immediate { ttl_secs: u64 },
    // 窗口内聚合：满 max_items 立即 flush，否则窗口到期由后台 ticker flush
    Batch { window_secs: u64, max_items: usize, ttl_secs: u64 },
}

// 渲染所需的业务数据。
#[derive(Clone, Debug)]
pub struct NotifyPayload {
    pub file_name: String,
    pub size_bytes: Option<u64>,
    // 手动下载链接与失败原因（仅 ManualLargeFile 用，其余事件传 None）。
    pub url: Option<String>,
    pub reason: Option<String>,
}

// 一个通知类型的完整声明：id / 事件 / 渲染 / 默认投递 / 是否参与删原消息。
pub struct Notifier {
    pub id: &'static str,
    pub event: NotifyEvent,
    pub render: fn(&NotifyPayload) -> String,
    // 批量汇总的标题模板（含 {count}）；None 表示该类型不支持批量。
    pub batch_headline: Option<&'static str>,
    pub default_delivery: Delivery,
    pub delete_original: bool,
}

// 文件名统一用 <code> 包住：既防 Telegram 把 "V2.zip" 之类当域名加链接下划线，
// 又方便用户复制。内容做 HTML 转义，避免文件名里的 & < > " 破坏 HTML 结构。
fn code(text: &str) -> String {
    format!("<code>{}</code>", crate::api::escape_html(text))
}

fn render_read(payload: &NotifyPayload) -> String {
    format!("📥 已读取消息: {}", code(&payload.file_name))
}

fn render_queued(payload: &NotifyPayload) -> String {
    format!("📥 已添加下载: {}", code(&payload.file_name))
}

fn render_completed(payload: &NotifyPayload) -> String {
    format!("已完成下载: {}", code(&payload.file_name))
}

fn render_failed(payload: &NotifyPayload) -> String {
    format!("下载失败，消息已保留待重试: {}", code(&payload.file_name))
}

fn render_manual_large(payload: &NotifyPayload) -> String {
    let mut text = format!("⚠️ 需要手动下载: {}", code(&payload.file_name));
    if let Some(url) = &payload.url {
        // URL 只转义不包 code：保持可点击；<code> 里的链接 Telegram 不会自动识别。
        text.push_str(&format!("\n链接: {}", crate::api::escape_html(url)));
    }
    if let Some(reason) = &payload.reason {
        text.push_str(&format!("\n原因: {}", crate::api::escape_html(reason)));
    }
    text
}

pub fn render_duplicate(payload: &NotifyPayload) -> String {
    format!("⏭️ 文件已下载/处理中，跳过重复: {}", code(&payload.file_name))
}

// 静态注册表：编译期确定，函数指针无虚表、无堆分配。
// delete_original 保持现状语义（下载成功删原消息、失败保留），不因通知静音而改变。
pub static NOTIFIERS: &[Notifier] = &[
    Notifier {
        id: "read",
        event: NotifyEvent::Read,
        render: render_read,
        batch_headline: None,
        // 默认静音：与"已添加下载"信息重复，逐条发会刷屏。
        default_delivery: Delivery::Silent,
        delete_original: false,
    },
    Notifier {
        id: "queued",
        event: NotifyEvent::Queued,
        render: render_queued,
        batch_headline: Some("📥 已添加 {count} 个下载："),
        default_delivery: Delivery::Batch { window_secs: 8, max_items: 10, ttl_secs: 30 },
        delete_original: false,
    },
    Notifier {
        id: "completed",
        event: NotifyEvent::Completed,
        render: render_completed,
        batch_headline: Some("✅ 已完成 {count} 个："),
        default_delivery: Delivery::Batch { window_secs: 8, max_items: 10, ttl_secs: 30 },
        // 下载成功删原消息：现状默认行为，必须保持 true。
        delete_original: true,
    },
    Notifier {
        id: "failed",
        event: NotifyEvent::Failed,
        render: render_failed,
        batch_headline: None,
        // 失败回复常驻不删：排查依据要留在群里。
        default_delivery: Delivery::Immediate { ttl_secs: 0 },
        delete_original: false,
    },
    Notifier {
        id: "duplicate",
        event: NotifyEvent::Duplicate,
        render: render_duplicate,
        batch_headline: None,
        // 默认静音：重复文件不逐条提示（仍会记 pending 供 /dedup 清理）。
        default_delivery: Delivery::Silent,
        delete_original: false,
    },
    Notifier {
        id: "manual_large",
        event: NotifyEvent::ManualLargeFile,
        render: render_manual_large,
        batch_headline: None,
        // 手动下载链接必须看到且不能自毁（用户要复制链接）。
        default_delivery: Delivery::Immediate { ttl_secs: 0 },
        delete_original: false,
    },
];

// 注册后的运行期形态：默认值 +（后续步骤的）配置覆盖结果。
pub struct Registered {
    pub id: &'static str,
    pub render: fn(&NotifyPayload) -> String,
    pub batch_headline: Option<&'static str>,
    pub delivery: Delivery,
    pub delete_original: bool,
}

// 事件 → 按注册顺序排列的通知类型；允许一事件多类型（当前每事件一个）。
pub struct Registry {
    by_event: HashMap<NotifyEvent, Vec<Registered>>,
}

impl Registry {
    // 只用注册表默认值建索引（测试与无配置场景）。
    pub fn from_defaults() -> Self {
        Self::build(|_| None)
    }

    // 按 message_policy.json 的 notify.<id> 覆盖 delivery / delete_original。
    pub fn from_policy(policy: &MessagePolicy) -> Self {
        Self::build(|id| policy.notify.get(id))
    }

    fn build<'a>(lookup: impl Fn(&str) -> Option<&'a NotifyOverride>) -> Self {
        let mut by_event: HashMap<NotifyEvent, Vec<Registered>> = HashMap::new();
        for def in NOTIFIERS {
            let override_cfg = lookup(def.id);
            let delivery = match override_cfg.and_then(|item| item.delivery.clone()) {
                Some(DeliveryConfig::Silent) => Delivery::Silent,
                Some(DeliveryConfig::Immediate { ttl_secs }) => Delivery::Immediate { ttl_secs },
                Some(DeliveryConfig::Batch { window_secs, max_items, ttl_secs }) => {
                    Delivery::Batch { window_secs, max_items, ttl_secs }
                }
                None => def.default_delivery,
            };
            let delete_original = override_cfg
                .and_then(|item| item.delete_original)
                .unwrap_or(def.delete_original);
            by_event.entry(def.event).or_default().push(Registered {
                id: def.id,
                render: def.render,
                batch_headline: def.batch_headline,
                delivery,
                delete_original,
            });
        }
        Self { by_event }
    }

    pub fn notifiers_for(&self, event: NotifyEvent) -> &[Registered] {
        self.by_event.get(&event).map(|list| list.as_slice()).unwrap_or(&[])
    }

    // 该事件是否要删原消息：多类型时任一声明 true 即删。
    pub fn delete_original_for(&self, event: NotifyEvent) -> bool {
        self.notifiers_for(event).iter().any(|item| item.delete_original)
    }
}

// 进程级只读注册表：首次使用时按当前策略（含 JSON 覆盖）建一次。
pub fn registry() -> &'static Registry {
    static GLOBAL: OnceLock<Registry> = OnceLock::new();
    GLOBAL.get_or_init(|| Registry::from_policy(MessagePolicy::global()))
}

// ============ Batch 聚合缓冲 ============
// 按 (chat_id, notifier.id) 分桶：窗口从第一条进入时开始计时，
// 满 max_items 立即 flush，否则窗口到期由后台 ticker flush。
// 缓冲在内存，进程崩溃会丢（都是状态提示，任务状态不依赖它）。

struct Bucket {
    items: Vec<NotifyPayload>,
    opened_at: Instant,
    window: Duration,
    max_items: usize,
    ttl_secs: u64,
    headline: &'static str,
}

type BucketKey = (i64, &'static str);

fn buckets() -> &'static Mutex<HashMap<BucketKey, Bucket>> {
    static GLOBAL: OnceLock<Mutex<HashMap<BucketKey, Bucket>>> = OnceLock::new();
    GLOBAL.get_or_init(|| Mutex::new(HashMap::new()))
}

// 推入一条待聚合通知；桶满时返回该桶（调用方立即 flush），否则返回 None 等窗口到期。
fn push_to_bucket(
    chat_id: i64,
    notifier: &Registered,
    payload: NotifyPayload,
    window_secs: u64,
    max_items: usize,
    ttl_secs: u64,
) -> Option<Bucket> {
    let headline = notifier.batch_headline?;
    let mut guard = buckets().lock().unwrap_or_else(|err| err.into_inner());
    let key: BucketKey = (chat_id, notifier.id);
    let bucket = guard.entry(key).or_insert_with(|| Bucket {
        items: Vec::new(),
        opened_at: Instant::now(),
        window: Duration::from_secs(window_secs),
        max_items,
        ttl_secs,
        headline,
    });
    bucket.items.push(payload);
    if bucket.items.len() >= bucket.max_items {
        return guard.remove(&key);
    }
    None
}

// 取走所有窗口已到期的桶（纯逻辑，便于测试）；无到期返回空。
fn take_expired_buckets() -> Vec<(BucketKey, Bucket)> {
    let mut guard = buckets().lock().unwrap_or_else(|err| err.into_inner());
    let expired: Vec<BucketKey> = guard
        .iter()
        .filter(|(_, bucket)| bucket.opened_at.elapsed() >= bucket.window)
        .map(|(key, _)| *key)
        .collect();
    expired.into_iter().filter_map(|key| guard.remove(&key).map(|b| (key, b))).collect()
}

// 汇总渲染：标题 + 每行「- 文件名 (大小MB)」，整行用 <code> 包住。
// 需求：① 窗口聚合把 N 条压成 1 条避免刷屏；② 文件名带点号会被 Telegram 当域名加下划线，
//       整行包 code 既防误链接，又方便用户一键复制整行。
fn render_batch(headline: &str, items: &[NotifyPayload]) -> String {
    let mut text = headline.replace("{count}", &items.len().to_string());
    for item in items {
        let line = match item.size_bytes {
            Some(bytes) => format!(
                "- {} ({:.1}MB)",
                item.file_name,
                bytes as f64 / 1024.0 / 1024.0
            ),
            None => format!("- {}", item.file_name),
        };
        text.push_str(&format!("\n{}", code(&line)));
    }
    text
}

// 发送上下文：发到哪个群、挂在哪条消息下。
pub struct NotifySender<'a> {
    pub client: &'a reqwest::Client,
    pub base: &'a str,
    pub chat_id: i64,
    pub reply_to: Option<i64>,
}

// 统一出口：按事件查注册表，按各类型的投递策略分发。
// 返回最后一个实际发出的消息 id：Silent / 仅入缓冲未 flush 时返回 None。
// 去重功能需要这个 id 记 pending 供 /dedup 清理，故从 send 层一路传回。
pub async fn emit_notify(
    event: NotifyEvent,
    sender: &NotifySender<'_>,
    payload: &NotifyPayload,
) -> Result<Option<i64>> {
    let mut sent: Option<i64> = None;
    for item in registry().notifiers_for(event) {
        match item.delivery {
            Delivery::Silent => {
                tracing::info!(notifier = item.id, ?event, "通知按注册表策略静音（不发送）");
            }
            Delivery::Immediate { ttl_secs } => {
                let text = (item.render)(payload);
                let message_id = crate::api::send_status_with_ttl(
                    sender.client,
                    sender.base,
                    sender.chat_id,
                    sender.reply_to,
                    &text,
                    ttl_secs,
                )
                .await?;
                sent = Some(message_id);
            }
            Delivery::Batch { window_secs, max_items, ttl_secs } => {
                // 汇总消息覆盖多个原消息，不挂 reply_to。
                if let Some(bucket) = push_to_bucket(
                    sender.chat_id,
                    item,
                    payload.clone(),
                    window_secs,
                    max_items,
                    ttl_secs,
                ) {
                    let text = render_batch(bucket.headline, &bucket.items);
                    let message_id = crate::api::send_status_with_ttl(
                        sender.client,
                        sender.base,
                        sender.chat_id,
                        None,
                        &text,
                        bucket.ttl_secs,
                    )
                    .await?;
                    sent = Some(message_id);
                }
            }
        }
    }
    Ok(sent)
}

// 后台 flusher：周期检查窗口到期的桶并 flush；interval 可注入（测试用短间隔）。
pub fn spawn_batch_flusher(client: Arc<reqwest::Client>, base: String, interval: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            ticker.tick().await;
            for ((chat_id, notifier_id), bucket) in take_expired_buckets() {
                let text = render_batch(bucket.headline, &bucket.items);
                tracing::info!(notifier = notifier_id, chat_id, count = bucket.items.len(), "批量通知窗口到期，合并发送");
                if let Err(err) = crate::api::send_status_with_ttl(
                    &client,
                    &base,
                    chat_id,
                    None,
                    &text,
                    bucket.ttl_secs,
                )
                .await
                {
                    tracing::warn!(error = %err, "发送批量通知失败");
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(name: &str) -> NotifyPayload {
        NotifyPayload {
            file_name: name.to_string(),
            size_bytes: Some(10 * 1024 * 1024),
            url: None,
            reason: None,
        }
    }

    fn queued() -> &'static Registered {
        // 取注册表里 queued 的运行期形态，供缓冲测试使用。
        &registry().notifiers_for(NotifyEvent::Queued)[0]
    }

    #[test]
    fn registry_indexes_every_event() {
        let reg = Registry::from_defaults();
        for event in [
            NotifyEvent::Read,
            NotifyEvent::Queued,
            NotifyEvent::Completed,
            NotifyEvent::Failed,
            NotifyEvent::ManualLargeFile,
            NotifyEvent::Duplicate,
        ] {
            assert_eq!(reg.notifiers_for(event).len(), 1, "每个事件应有一个通知类型");
        }
    }

    #[test]
    fn read_is_silent_and_completed_deletes_original() {
        let reg = Registry::from_defaults();
        assert_eq!(reg.notifiers_for(NotifyEvent::Read)[0].delivery, Delivery::Silent);
        // 删除语义不受静音/批量影响：下载成功仍删原消息，失败仍保留。
        assert!(reg.delete_original_for(NotifyEvent::Completed));
        assert!(!reg.delete_original_for(NotifyEvent::Failed));
        assert!(!reg.delete_original_for(NotifyEvent::Read));
    }

    #[test]
    fn queued_and_completed_are_batched_by_default() {
        let reg = Registry::from_defaults();
        assert_eq!(
            reg.notifiers_for(NotifyEvent::Queued)[0].delivery,
            Delivery::Batch { window_secs: 8, max_items: 10, ttl_secs: 30 }
        );
        assert!(reg.notifiers_for(NotifyEvent::Queued)[0].batch_headline.is_some());
        // 失败必须立即可见，不参与批量。
        assert_eq!(
            reg.notifiers_for(NotifyEvent::Failed)[0].delivery,
            Delivery::Immediate { ttl_secs: 0 }
        );
    }

    #[test]
    fn json_override_changes_delivery_and_delete_flag() {
        let mut policy = MessagePolicy::default();
        policy.notify.insert(
            "read".to_string(),
            NotifyOverride {
                delivery: Some(DeliveryConfig::Immediate { ttl_secs: 20 }),
                delete_original: None,
            },
        );
        policy.notify.insert(
            "queued".to_string(),
            NotifyOverride {
                delivery: Some(DeliveryConfig::Silent),
                delete_original: None,
            },
        );
        policy.notify.insert(
            "completed".to_string(),
            NotifyOverride { delivery: None, delete_original: Some(false) },
        );
        let reg = Registry::from_policy(&policy);
        // read 从默认静音改成立即发
        assert_eq!(
            reg.notifiers_for(NotifyEvent::Read)[0].delivery,
            Delivery::Immediate { ttl_secs: 20 }
        );
        // queued 从默认批量改成静音
        assert_eq!(reg.notifiers_for(NotifyEvent::Queued)[0].delivery, Delivery::Silent);
        // completed 只覆盖 delete_original，投递策略仍用默认值
        assert!(!reg.delete_original_for(NotifyEvent::Completed));
        assert_eq!(
            reg.notifiers_for(NotifyEvent::Completed)[0].delivery,
            Delivery::Batch { window_secs: 8, max_items: 10, ttl_secs: 30 }
        );
        // 未覆盖的类型保持默认
        assert_eq!(
            reg.notifiers_for(NotifyEvent::Failed)[0].delivery,
            Delivery::Immediate { ttl_secs: 0 }
        );
    }

    #[test]
    fn unknown_notifier_id_in_override_is_ignored() {
        let mut policy = MessagePolicy::default();
        policy.notify.insert(
            "no_such_notifier".to_string(),
            NotifyOverride {
                delivery: Some(DeliveryConfig::Silent),
                delete_original: Some(true),
            },
        );
        // 不认识的 id 不应影响任何已注册类型。
        let reg = Registry::from_policy(&policy);
        assert_eq!(reg.notifiers_for(NotifyEvent::Read)[0].delivery, Delivery::Silent);
        assert!(reg.delete_original_for(NotifyEvent::Completed));
    }

    #[test]
    fn bucket_flushes_when_full() {
        let chat = -100_001;
        // 逐条推入前 9 条：未满 max_items 时返回 None（等窗口）。
        for index in 0..9 {
            let full = push_to_bucket(chat, queued(), payload(&format!("f{}.zip", index)), 8, 10, 30);
            assert!(full.is_none(), "未满 max_items 不应 flush");
        }
        // 第 10 条：桶满，立即返回整桶。
        let full = push_to_bucket(chat, queued(), payload("f9.zip"), 8, 10, 30);
        let bucket = full.expect("满 max_items 应立即 flush");
        assert_eq!(bucket.items.len(), 10);
        // flush 后桶应被移除，窗口内不会再被 ticker 重复取走。
        assert!(take_expired_buckets().iter().all(|(key, _)| key.0 != chat));
    }

    #[test]
    fn expired_window_is_taken_by_flusher() {
        let chat = -100_002;
        // 窗口设为 0 秒：推入后立即视为到期。
        assert!(push_to_bucket(chat, queued(), payload("a.zip"), 0, 10, 30).is_none());
        let expired = take_expired_buckets();
        let found = expired.iter().find(|(key, _)| key.0 == chat);
        assert!(found.is_some(), "窗口到期应由 flusher 取走");
        assert_eq!(found.unwrap().1.items.len(), 1);
    }

    #[test]
    fn batch_render_lists_items_with_size() {
        let items = vec![payload("a.zip"), payload("b.rar")];
        let text = render_batch("📥 已添加 {count} 个下载：", &items);
        assert!(text.starts_with("📥 已添加 2 个下载："));
        // 整行包 code：防 Telegram 把 a.zip 当域名加下划线，且方便复制。
        assert!(text.contains("\n<code>- a.zip (10.0MB)</code>"));
        assert!(text.contains("\n<code>- b.rar (10.0MB)</code>"));
    }

    #[test]
    fn single_render_wraps_file_name_in_code() {
        let text = render_completed(&payload("V2.zip"));
        assert_eq!(text, "已完成下载: <code>V2.zip</code>");
    }

    #[test]
    fn render_escapes_html_special_chars_in_file_name() {
        // 文件名含 & < > " 时必须转义，否则 HTML parse_mode 会拒发或破坏结构。
        let text = render_completed(&payload("a&b<c>d\"e.zip"));
        assert_eq!(
            text,
            "已完成下载: <code>a&amp;b&lt;c&gt;d&quot;e.zip</code>"
        );
    }

    #[test]
    fn batch_render_escapes_special_chars() {
        let text = render_batch("✅ 已完成 {count} 个：", &[payload("x&y.zip")]);
        assert!(text.contains("<code>- x&amp;y.zip (10.0MB)</code>"));
    }
}
