// C3：显式任务状态机。把此前"字符串 done / 对象 downloading / retry_at 字段 / direct_link"
// 四种隐式编码，收敛成一个显式 enum + 合法转移表。
// 需求：17 个消费方此前各自 match JSON 形态猜状态，同一事实多种表达，容易误判
//       （实测 web stats 混合类型计数 bug）。显式状态让消费方只认一种结构。
// 设计：Rust enum + serde(tag="state")，单二进制、无第三方状态机 crate。

use serde::{Deserialize, Serialize};

// 任务的显式状态。每个变体自带数据，不再靠"有无 retry_at"等外部字段推断。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TaskState {
    // 收到消息，尚未入队（预留：当前收到即入队，此态短暂）
    Received,
    // 已入队，等待下载
    Queued,
    // 解析直链中
    Parsing,
    // 下载中
    Downloading,
    // 失败冷却等待；at 为下次允许重试的 unix 秒
    RetryWait { at: i64 },
    // 提交中（.part → 目标路径）
    Committing,
    // 完成（终态）
    Done,
    // 失败（保留供排查；reason 说明原因）
    Failed { reason: String },
}

impl TaskState {
    // 是否终态：Done 不再转移；Failed 保留供排查，由显式清理移除。
    pub fn is_terminal(&self) -> bool {
        matches!(self, TaskState::Done | TaskState::Failed { .. })
    }

    // 合法转移表：主链 + 重试支链。终态不可再转移。
    // 需求：不变量要靠转移表守住（Done→Queued 这样的非法转移必须被拒）。
    pub fn can_transition(from: &TaskState, to: &TaskState) -> bool {
        if from.is_terminal() {
            return false;
        }
        matches!(
            (from, to),
            (TaskState::Received, TaskState::Queued)
                | (TaskState::Queued, TaskState::Parsing)
                | (TaskState::Parsing, TaskState::Downloading)
                | (TaskState::Downloading, TaskState::Committing)
                | (TaskState::Committing, TaskState::Done)
                // 非终态遇到失败 → Failed 或 RetryWait
                | (TaskState::Parsing, TaskState::Failed { .. })
                | (TaskState::Downloading, TaskState::Failed { .. })
                | (TaskState::Committing, TaskState::Failed { .. })
                | (TaskState::Parsing, TaskState::RetryWait { .. })
                | (TaskState::Downloading, TaskState::RetryWait { .. })
                | (TaskState::RetryWait { .. }, TaskState::Downloading)
        )
    }

    // 从旧 state.json 的 tasks 分节值转成显式状态（迁移脚本 + state.rs 共用）。
    // 旧格式：done 字符串 / {status:"downloading",retry_at} / {status:"direct_link"}（直链缓存，非任务状态）。
    // 返回 None 表示"这不是任务状态"（如 direct_link 缓存、未知格式），由调用方另行处理。
    pub fn from_legacy(value: &serde_json::Value, now: i64) -> Option<TaskState> {
        match value {
            serde_json::Value::String(tag) if tag == "done" => Some(TaskState::Done),
            serde_json::Value::Object(map) => {
                let status = map.get("status").and_then(|v| v.as_str()).unwrap_or("");
                if status != "downloading" {
                    // direct_link / 未知 status 都不是任务状态。
                    return None;
                }
                let retry_at = map.get("retry_at").and_then(|v| v.as_i64()).unwrap_or(0);
                if retry_at > now {
                    Some(TaskState::RetryWait { at: retry_at })
                } else {
                    Some(TaskState::Downloading)
                }
            }
            _ => None,
        }
    }

    // 是否可重试：RetryWait 且 at<=now，或 Downloading/Queued（中断恢复）。
    pub fn is_retry_due(&self, now: i64) -> bool {
        match self {
            TaskState::RetryWait { at } => *at <= now,
            TaskState::Downloading | TaskState::Queued | TaskState::Parsing => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serde_roundtrip() {
        for state in [
            TaskState::Received,
            TaskState::Queued,
            TaskState::Parsing,
            TaskState::Downloading,
            TaskState::RetryWait { at: 123 },
            TaskState::Committing,
            TaskState::Done,
            TaskState::Failed { reason: "x".into() },
        ] {
            let json = serde_json::to_string(&state).unwrap();
            let back: TaskState = serde_json::from_str(&json).unwrap();
            assert_eq!(state, back);
        }
    }

    #[test]
    fn main_chain_transitions() {
        assert!(TaskState::can_transition(&TaskState::Received, &TaskState::Queued));
        assert!(TaskState::can_transition(&TaskState::Queued, &TaskState::Parsing));
        assert!(TaskState::can_transition(&TaskState::Parsing, &TaskState::Downloading));
        assert!(TaskState::can_transition(&TaskState::Downloading, &TaskState::Committing));
        assert!(TaskState::can_transition(&TaskState::Committing, &TaskState::Done));
        // 跳级非法
        assert!(!TaskState::can_transition(&TaskState::Received, &TaskState::Done));
    }

    #[test]
    fn terminal_states_cannot_transition() {
        assert!(!TaskState::can_transition(&TaskState::Done, &TaskState::Queued));
        assert!(!TaskState::can_transition(
            &TaskState::Failed { reason: "x".into() },
            &TaskState::Downloading
        ));
    }

    #[test]
    fn retry_transitions() {
        assert!(TaskState::can_transition(
            &TaskState::Downloading,
            &TaskState::RetryWait { at: 1 }
        ));
        assert!(TaskState::can_transition(
            &TaskState::RetryWait { at: 1 },
            &TaskState::Downloading
        ));
    }

    #[test]
    fn from_legacy_formats() {
        let now = 1000;
        assert_eq!(
            TaskState::from_legacy(&serde_json::json!("done"), now),
            Some(TaskState::Done)
        );
        assert_eq!(
            TaskState::from_legacy(
                &serde_json::json!({"status":"downloading","retry_at":2000}),
                now
            ),
            Some(TaskState::RetryWait { at: 2000 })
        );
        assert_eq!(
            TaskState::from_legacy(
                &serde_json::json!({"status":"downloading","retry_at":0}),
                now
            ),
            Some(TaskState::Downloading)
        );
        // direct_link 缓存不是任务状态
        assert_eq!(
            TaskState::from_legacy(&serde_json::json!({"status":"direct_link","url":"x"}), now),
            None
        );
    }

    #[test]
    fn retry_due_by_time() {
        assert!(TaskState::RetryWait { at: 99 }.is_retry_due(100));
        assert!(!TaskState::RetryWait { at: 101 }.is_retry_due(100));
        assert!(TaskState::Downloading.is_retry_due(100));
        assert!(!TaskState::Done.is_retry_due(100));
    }
}
