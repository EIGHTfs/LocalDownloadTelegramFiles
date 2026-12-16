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
    // 以下两类是命令回复（请求-响应），不进通知注册表；
    // 生命周期通知与重复跳过提示已由 notify 注册表接管。
    // /switch 等命令的回复
    SwitchCommand,
    // 自动去重提示
    DedupNotice,
}

// 删原消息策略：按下载结果类型决定是否删除用户转发的原消息。
// 需求意图：delete_after 是总开关（env DELETE_AFTER_DOWNLOAD），这里只决定"总开关开了以后哪些类型删"。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct DeleteOriginalPolicy {
    pub switch_off: bool,
}

impl Default for DeleteOriginalPolicy {
    fn default() -> Self {
        Self { switch_off: false }
    }
}

// 状态回复存活秒数策略：0 表示该类型不发送回复。
// 需求意图：缺省全部 30 秒，与既有 ephemeral 行为完全一致（零破坏）。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct StatusReplyPolicy {
    pub switch_command: i64,
    pub dedup_notice: i64,
}

impl Default for StatusReplyPolicy {
    fn default() -> Self {
        Self {
            switch_command: 30,
            dedup_notice: 30,
        }
    }
}

// 通知注册表的投递策略覆盖（JSON 形态，与 notify::Delivery 一一对应）。
// 配置只覆盖"发不发、怎么发、何时删"，不覆盖文案（文案属于代码逻辑）。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryConfig {
    // 不发，只记日志
    Silent,
    // 立即发；ttl_secs=0 表示常驻不删
    Immediate { ttl_secs: u64 },
    // 窗口内聚合
    Batch { window_secs: u64, max_items: usize, ttl_secs: u64 },
}

// 按 notifier.id 覆盖：未写的字段沿用注册表默认值。
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct NotifyOverride {
    pub delivery: Option<DeliveryConfig>,
    pub delete_original: Option<bool>,
}

// 整体策略：命令回复策略 + 通知注册表覆盖，字段缺失时各自回退默认值。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct MessagePolicy {
    pub delete_original: DeleteOriginalPolicy,
    pub status_reply_ttl_secs: StatusReplyPolicy,
    // 通知注册表覆盖：键为 notifier.id（read/queued/completed/failed/manual_large/duplicate）。
    pub notify: std::collections::HashMap<String, NotifyOverride>,
}

impl Default for MessagePolicy {
    fn default() -> Self {
        Self {
            delete_original: DeleteOriginalPolicy::default(),
            status_reply_ttl_secs: StatusReplyPolicy::default(),
            notify: std::collections::HashMap::new(),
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
            StatusReplyKind::SwitchCommand => self.delete_original.switch_off,
            StatusReplyKind::DedupNotice => false,
        }
    }
}

// 通知文案集中定义：把散落在 tasks/runtime 的用户可见文案收口，便于以后统一改措辞。
// 需求意图：只做字符串收敛，参数与格式保持逐字节不变，不改变任何行为。

