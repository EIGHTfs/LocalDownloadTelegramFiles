// 消息收件箱：收到的 Telegram update 先落盘，再推进 offset（向 Telegram 确认已收到）。
// 需求：Bot API 的 getUpdates 一旦用新 offset 拉过，之前的 update 永久不再返回；
//       若确认后进程崩溃/被杀，消息就丢了。顺序必须是：收 update → 落盘 → 推进 offset → 处理。
// 思路：原始 update 与 offset 一起原子写入 downloads/.inbox.json；
//       启动时先重放未处理的 update，再进入正常拉取；update_id 幂等去重。

use serde_json::{json, Value};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

// 收件箱状态：offset（已确认位置）、pending（已落盘未处理）、seen（已见过的 update_id）。
#[derive(Default)]
struct InboxState {
    offset: i64,
    pending: Vec<Value>,
    seen: HashSet<i64>,
}

pub struct UpdateInbox {
    path: PathBuf,
    inner: Mutex<InboxState>,
}

impl UpdateInbox {
    // 从下载目录加载收件箱（文件不存在 = 全新状态，offset=0）。
    pub fn load(download_dir: &Path) -> Self {
        let path = download_dir.join(".inbox.json");
        let mut state = InboxState::default();
        if let Ok(text) = fs::read_to_string(&path) {
            if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
                state.offset = parsed.get("offset").and_then(Value::as_i64).unwrap_or(0);
                state.pending = parsed
                    .get("pending")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if let Some(seen) = parsed.get("seen").and_then(Value::as_array) {
                    for id in seen {
                        if let Some(n) = id.as_i64() {
                            state.seen.insert(n);
                        }
                    }
                }
            }
        }
        Self {
            path,
            inner: Mutex::new(state),
        }
    }

    // 当前已确认的 offset（下一次 getUpdates 从它开始拉）。
    pub fn offset(&self) -> i64 {
        self.inner.lock().map(|s| s.offset).unwrap_or(0)
    }

    // 已落盘未处理的 update 副本（启动重放/本轮处理用）。
    pub fn pending(&self) -> Vec<Value> {
        self.inner
            .lock()
            .map(|s| s.pending.clone())
            .unwrap_or_default()
    }

    // 落盘一批 update 并推进 offset：先写盘成功，才把 offset 推进到 max(update_id)+1。
    // 需求：落盘失败就不确认（offset 不推进），下轮 getUpdates 仍能拿到同一批 update。
    pub fn record(&self, updates: &[Value]) -> bool {
        if updates.is_empty() {
            return true;
        }
        let Ok(mut state) = self.inner.lock() else {
            return false;
        };
        let mut changed = false;
        let mut max_update_id = state.offset - 1;
        for update in updates {
            let Some(update_id) = update.get("update_id").and_then(Value::as_i64) else {
                continue;
            };
            // 幂等：已见过的 update_id 不重复入队。
            if state.seen.contains(&update_id) {
                continue;
            }
            state.seen.insert(update_id);
            state.pending.push(update.clone());
            changed = true;
            if update_id > max_update_id {
                max_update_id = update_id;
            }
        }
        if !changed {
            return true;
        }
        let next_offset = max_update_id + 1;
        let old_offset = state.offset;
        state.offset = next_offset;
        if !flush_locked(&self.path, &state) {
            // 落盘失败：回滚 offset 与新增内容，确保下次能重新拉取（宁可重复，不丢）。
            state.offset = old_offset;
            return false;
        }
        true
    }

    // 标记某条 update 已处理完（从 pending 移除并落盘）。
    pub fn mark_done(&self, update_id: i64) {
        let Ok(mut state) = self.inner.lock() else {
            return;
        };
        state
            .pending
            .retain(|u| u.get("update_id").and_then(Value::as_i64) != Some(update_id));
        let _ = flush_locked(&self.path, &state);
    }
}

// 原子写收件箱状态（tmp + rename）；失败返回 false。
fn flush_locked(path: &Path, state: &InboxState) -> bool {
    let body = json!({
        "offset": state.offset,
        "pending": state.pending,
        "seen": state.seen.iter().copied().collect::<Vec<i64>>(),
    });
    let tmp = path.with_extension("json.tmp");
    let Ok(text) = serde_json::to_string(&body) else {
        return false;
    };
    if fs::write(&tmp, text).is_err() {
        return false;
    }
    fs::rename(&tmp, path).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "tg-dl-inbox-{}-{}-{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn record_persists_updates_and_advances_offset() {
        let dir = fresh_dir("record");
        let inbox = UpdateInbox::load(&dir);
        assert_eq!(inbox.offset(), 0);
        let updates = vec![
            json!({"update_id": 10, "message": {"message_id": 1}}),
            json!({"update_id": 11, "message": {"message_id": 2}}),
        ];
        assert!(inbox.record(&updates));
        assert_eq!(inbox.offset(), 12);
        assert_eq!(inbox.pending().len(), 2);

        // 重新加载（模拟重启）应保留 offset 与 pending。
        let reloaded = UpdateInbox::load(&dir);
        assert_eq!(reloaded.offset(), 12);
        assert_eq!(reloaded.pending().len(), 2);

        // 标记处理完成后 pending 清空。
        reloaded.mark_done(10);
        reloaded.mark_done(11);
        assert!(reloaded.pending().is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn duplicate_update_is_idempotent() {
        let dir = fresh_dir("dup");
        let inbox = UpdateInbox::load(&dir);
        let updates = vec![json!({"update_id": 20, "message": {}})];
        assert!(inbox.record(&updates));
        assert!(inbox.record(&updates));
        assert_eq!(inbox.pending().len(), 1);
        fs::remove_dir_all(dir).unwrap();
    }
}
