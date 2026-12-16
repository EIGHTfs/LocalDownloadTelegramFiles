// 通知注册表：每个能回复的消息类型自己声明「监听什么事件、怎么渲染、怎么投递」，
// 宿主按事件查表分发。业务代码只 emit_notify(event, payload)，不再判断发不发。
// 需求：此前「哪些发、哪些不发」散落在 StatusReplyKind 多处 match 与调用点判断里，
//       加一个通知类型要改 4 处；改成数据驱动的注册表后收成一处。
// 设计：单二进制、无动态加载，用静态函数指针表存定义 + 启动期建索引。
//       命令回复（/switch /dedup 等）是请求-响应，不进本表，继续走独立 Immediate+TTL 路径。

use anyhow::Result;
use std::collections::HashMap;
use std::sync::OnceLock;

// 命令回复策略（/switch、/dedup 等请求-响应）留在 policy 子模块，不进主注册表。
pub mod policy;
pub use policy::{DeleteOriginalPolicy, MessagePolicy, StatusReplyKind, StatusReplyPolicy};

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
}

// 投递策略：配置只覆盖这一层，文案属于代码逻辑不在配置里。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    // 不发 Telegram，只记结构化日志
    Silent,
    // 立即发；ttl_secs=0 表示常驻不删（区别于 Silent：发但不安排自毁）
    Immediate { ttl_secs: u64 },
}

// 渲染所需的业务数据。
pub struct NotifyPayload {
    pub file_name: String,
}

// 一个通知类型的完整声明：id / 事件 / 渲染 / 默认投递 / 是否参与删原消息。
pub struct Notifier {
    pub id: &'static str,
    pub event: NotifyEvent,
    pub render: fn(&NotifyPayload) -> String,
    pub default_delivery: Delivery,
    pub delete_original: bool,
}

fn render_read(payload: &NotifyPayload) -> String {
    format!("📥 已读取消息: {}", payload.file_name)
}

fn render_queued(payload: &NotifyPayload) -> String {
    format!("📥 已添加下载: {}", payload.file_name)
}

fn render_completed(payload: &NotifyPayload) -> String {
    format!("已完成下载: {}", payload.file_name)
}

fn render_failed(payload: &NotifyPayload) -> String {
    format!("下载失败，消息已保留待重试: {}", payload.file_name)
}

// 静态注册表：编译期确定，函数指针无虚表、无数堆分配。
// delete_original 保持现状语义（下载成功删原消息、失败保留），不因通知静音而改变。
pub static NOTIFIERS: &[Notifier] = &[
    Notifier {
        id: "read",
        event: NotifyEvent::Read,
        render: render_read,
        // 默认静音：与"已添加下载"信息重复，逐条发会刷屏。
        default_delivery: Delivery::Silent,
        delete_original: false,
    },
    Notifier {
        id: "queued",
        event: NotifyEvent::Queued,
        render: render_queued,
        default_delivery: Delivery::Immediate { ttl_secs: 30 },
        delete_original: false,
    },
    Notifier {
        id: "completed",
        event: NotifyEvent::Completed,
        render: render_completed,
        default_delivery: Delivery::Immediate { ttl_secs: 30 },
        // 下载成功删原消息：现状默认行为，必须保持 true。
        delete_original: true,
    },
    Notifier {
        id: "failed",
        event: NotifyEvent::Failed,
        render: render_failed,
        // 失败回复常驻不删：排查依据要留在群里。
        default_delivery: Delivery::Immediate { ttl_secs: 0 },
        delete_original: false,
    },
];

// 注册后的运行期形态：默认值 +（后续步骤的）配置覆盖结果。
pub struct Registered {
    pub id: &'static str,
    pub render: fn(&NotifyPayload) -> String,
    pub delivery: Delivery,
    pub delete_original: bool,
}

// 事件 → 按注册顺序排列的通知类型；允许一事件多类型（当前每事件一个）。
pub struct Registry {
    by_event: HashMap<NotifyEvent, Vec<Registered>>,
}

impl Registry {
    pub fn from_defaults() -> Self {
        let mut by_event: HashMap<NotifyEvent, Vec<Registered>> = HashMap::new();
        for def in NOTIFIERS {
            by_event.entry(def.event).or_default().push(Registered {
                id: def.id,
                render: def.render,
                delivery: def.default_delivery,
                delete_original: def.delete_original,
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

// 进程级只读注册表：启动时建一次。
pub fn registry() -> &'static Registry {
    static GLOBAL: OnceLock<Registry> = OnceLock::new();
    GLOBAL.get_or_init(Registry::from_defaults)
}

// 发送上下文：发到哪个群、挂在哪条消息下。
pub struct NotifySender<'a> {
    pub client: &'a reqwest::Client,
    pub base: &'a str,
    pub chat_id: i64,
    pub reply_to: Option<i64>,
}

// 统一出口：按事件查注册表，按各类型的投递策略分发。
// 返回是否真的发了消息（Silent 返回 false）。
pub async fn emit_notify(
    event: NotifyEvent,
    sender: &NotifySender<'_>,
    payload: &NotifyPayload,
) -> Result<bool> {
    let mut sent = false;
    for item in registry().notifiers_for(event) {
        match item.delivery {
            Delivery::Silent => {
                tracing::info!(notifier = item.id, ?event, "通知按注册表策略静音（不发送）");
            }
            Delivery::Immediate { ttl_secs } => {
                let text = (item.render)(payload);
                crate::api::send_status_with_ttl(
                    sender.client,
                    sender.base,
                    sender.chat_id,
                    sender.reply_to,
                    &text,
                    ttl_secs,
                )
                .await?;
                sent = true;
            }
        }
    }
    Ok(sent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_indexes_every_event() {
        let reg = Registry::from_defaults();
        for event in [
            NotifyEvent::Read,
            NotifyEvent::Queued,
            NotifyEvent::Completed,
            NotifyEvent::Failed,
        ] {
            assert_eq!(reg.notifiers_for(event).len(), 1, "每个事件应有一个通知类型");
        }
    }

    #[test]
    fn read_is_silent_and_completed_deletes_original() {
        let reg = Registry::from_defaults();
        assert_eq!(reg.notifiers_for(NotifyEvent::Read)[0].delivery, Delivery::Silent);
        // 删除语义不受静音影响：下载成功仍删原消息，失败仍保留。
        assert!(reg.delete_original_for(NotifyEvent::Completed));
        assert!(!reg.delete_original_for(NotifyEvent::Failed));
        assert!(!reg.delete_original_for(NotifyEvent::Read));
    }

    #[test]
    fn render_uses_payload_file_name() {
        let payload = NotifyPayload { file_name: "a.zip".to_string() };
        assert_eq!(render_read(&payload), "📥 已读取消息: a.zip");
        assert_eq!(render_completed(&payload), "已完成下载: a.zip");
    }
}
