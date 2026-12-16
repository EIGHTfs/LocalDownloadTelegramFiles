// 消息处置策略：把"删原消息"与"状态回复存活秒数"按结果类型配置化。
// 需求意图：以后改行为只改 config/message_policy.json，不再改代码发版；
//           配置文件缺失/损坏/字段缺失一律回退默认值，做到零破坏、不阻断启动。
// 设计约束：只读配置，人工编辑，不做原子写；模块级 OnceLock 全局实例供 api/tasks/runtime 共用，
//           避免每个调用点手工传参；不依赖 config.rs，路径规则自带（MESSAGE_POLICY_CONFIG_DIR）。

use serde::Deserialize;
use std::path::{Path, PathBuf};

const MESSAGE_POLICY_FILE_NAME: &str = "message_policy.json";

// 状态回复类型：runtime 的每个 send_ephemeral_status 调用点按语义选一个 kind。
// 需求意图：TTL 按类型配置（例如失败回复 0 秒=不发送），所以必须先有稳定枚举再做查表。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusReplyKind {
    // 收到消息并占用任务时的"已读取消息"回执：与 Added（真正开始下载）语义不同，
    // 默认静音（TTL=0），避免每个文件都发一条；需要时可在 message_policy.json 打开。
    Read,
    Added,
    Completed,
    Failed,
    SkippedDuplicate,
    SwitchCommand,
    // 自动去重时发的"已删除重复消息"提示：走定时自毁，TTL 复用策略配置。
    DedupNotice,
}

// 删原消息策略：按下载结果类型决定是否删除用户转发的原消息。
// 需求意图：delete_after 是总开关（env DELETE_AFTER_DOWNLOAD），这里只决定"总开关开了以后哪些类型删"。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct DeleteOriginalPolicy {
    pub downloaded: bool,
    pub failed: bool,
    pub skipped_duplicate: bool,
    pub switch_off: bool,
}

impl Default for DeleteOriginalPolicy {
    fn default() -> Self {
        Self {
            downloaded: true,
            failed: false,
            skipped_duplicate: false,
            switch_off: false,
        }
    }
}

// 状态回复存活秒数策略：0 表示该类型不发送回复。
// 需求意图：缺省全部 30 秒，与既有 ephemeral 行为完全一致（零破坏）。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct StatusReplyPolicy {
    // "已读取消息"默认 0（不发）：它与"已添加下载"信息重复，逐条发会刷屏。
    pub read: i64,
    pub added: i64,
    pub completed: i64,
    pub failed: i64,
    pub skipped_duplicate: i64,
    pub switch_command: i64,
    pub dedup_notice: i64,
}

impl Default for StatusReplyPolicy {
    fn default() -> Self {
        Self {
            read: 0,
            added: 30,
            completed: 30,
            failed: 30,
            skipped_duplicate: 30,
            switch_command: 30,
            dedup_notice: 30,
        }
    }
}

// 整体策略：两部分组合，字段缺失时各自回退默认值。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct MessagePolicy {
    pub delete_original: DeleteOriginalPolicy,
    pub status_reply_ttl_secs: StatusReplyPolicy,
}

impl Default for MessagePolicy {
    fn default() -> Self {
        Self {
            delete_original: DeleteOriginalPolicy::default(),
            status_reply_ttl_secs: StatusReplyPolicy::default(),
        }
    }
}

impl MessagePolicy {
    // 读取配置：传 None 时用默认路径规则（MESSAGE_POLICY_CONFIG_DIR 或 ./config）。
    // 需求意图：文件不存在/损坏/结构异常都返回默认值，绝不 panic、不阻断启动。
    pub fn load(config_dir: Option<&Path>) -> Self {
        let dir = match config_dir {
            Some(dir) => dir.to_path_buf(),
            None => std::env::var("MESSAGE_POLICY_CONFIG_DIR")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("config")),
        };
        let path = dir.join(MESSAGE_POLICY_FILE_NAME);
        let content = match std::fs::read_to_string(&path) {
            Ok(content) => content,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Self::default(),
            Err(err) => {
                tracing::warn!(error = %err, ?path, "读取消息策略失败，使用默认值");
                return Self::default();
            }
        };
        match serde_json::from_str::<MessagePolicy>(&content) {
            Ok(policy) => policy,
            Err(err) => {
                tracing::warn!(error = %err, ?path, "消息策略文件损坏，使用默认值");
                Self::default()
            }
        }
    }

    // 全局共享策略实例：进程启动时加载一次，之后所有模块只读访问。
    pub fn global() -> &'static Self {
        static GLOBAL: std::sync::OnceLock<MessagePolicy> = std::sync::OnceLock::new();
        GLOBAL.get_or_init(|| Self::load(None))
    }

    // 按 kind 取状态回复 TTL；负数按 0 处理（0=不发送），避免非法配置造成长期残留消息。
    pub fn status_reply_ttl_secs(&self, kind: StatusReplyKind) -> i64 {
        let ttl = match kind {
            StatusReplyKind::Read => self.status_reply_ttl_secs.read,
            StatusReplyKind::Added => self.status_reply_ttl_secs.added,
            StatusReplyKind::Completed => self.status_reply_ttl_secs.completed,
            StatusReplyKind::Failed => self.status_reply_ttl_secs.failed,
            StatusReplyKind::SkippedDuplicate => self.status_reply_ttl_secs.skipped_duplicate,
            StatusReplyKind::SwitchCommand => self.status_reply_ttl_secs.switch_command,
            StatusReplyKind::DedupNotice => self.status_reply_ttl_secs.dedup_notice,
        };
        ttl.max(0)
    }

    // 该类型状态回复是否按策略跳过（TTL<=0）。api.rs 在发消息前调用它，0 秒一律不发。
    pub fn should_skip_status_reply(&self, kind: StatusReplyKind) -> bool {
        self.status_reply_ttl_secs(kind) == 0
    }

    // 按结果类型查"是否删原消息"策略。
    pub fn delete_original(&self, kind: StatusReplyKind) -> bool {
        match kind {
            // 已读取消息不涉及删除原消息（任务刚开始，原消息要留着）。
            StatusReplyKind::Read => false,
            StatusReplyKind::Added | StatusReplyKind::Completed => self.delete_original.downloaded,
            StatusReplyKind::Failed => self.delete_original.failed,
            StatusReplyKind::SkippedDuplicate => self.delete_original.skipped_duplicate,
            StatusReplyKind::SwitchCommand => self.delete_original.switch_off,
            StatusReplyKind::DedupNotice => false,
        }
    }
}

// 通知文案集中定义：把散落在 tasks/runtime 的用户可见文案收口，便于以后统一改措辞。
// 需求意图：只做字符串收敛，参数与格式保持逐字节不变，不改变任何行为。

pub fn notify_read_message(file_name: &str) -> String {
    format!("📥 已读取消息: {}", file_name)
}

pub fn notify_added_download(file_name: &str) -> String {
    format!("📥 已添加下载: {}", file_name)
}

pub fn notify_skipped_duplicate(file_name: &str) -> String {
    format!("⏭️ 文件已下载/处理中，跳过重复: {}", file_name)
}

pub fn notify_failed_retry(file_name: &str) -> String {
    format!("下载失败，消息已保留待重试: {}", file_name)
}

