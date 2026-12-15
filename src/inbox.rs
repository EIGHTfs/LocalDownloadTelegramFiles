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

// 去重窗口大小：只保留最近 SEEN_WINDOW 个已见 update_id。
// 需求：seen 无限增长会让状态文件持续膨胀；主游标 offset 已代表更早的更新被确认，
//       旧 id 无需长期保留，只需覆盖"乱序/重试"的近期窗口。
const SEEN_WINDOW: usize = 1000;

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
                    trim_seen(&mut state);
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
        let mut fresh: Vec<Value> = Vec::new();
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
            fresh.push(update.clone());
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
        trim_seen(&mut state);
        if !flush_locked(&self.path, &state) {
            // 落盘失败：回滚 offset 与新增内容，确保下次能重新拉取（宁可重复，不丢）。
            state.offset = old_offset;
            return false;
        }
        // 落盘成功后追加原始 payload 存档（best-effort，失败不影响主流程）。
        append_payload_archive(&self.path, &fresh);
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
        trim_seen(&mut state);
        let _ = flush_locked(&self.path, &state);
    }
}

// 原始 update payload 存档：追加写 .updates.jsonl（每行一条原始 Update JSON）。
// 需求：seen 只有 update_id 数字，反推不出任何消息内容；存档后可用 update_id 反查
//       chat_id / message_id / 文件名等（故障恢复、事后排查）。
// 思路：只追加（不随 mark_done 重写）；超过大小上限时把当前归档轮转为 .old 再重开。
const ARCHIVE_MAX_BYTES: u64 = 4 * 1024 * 1024;

fn archive_path(inbox_path: &Path) -> PathBuf {
    inbox_path.with_file_name(".updates.jsonl")
}

fn append_payload_archive(inbox_path: &Path, updates: &[Value]) {
    if updates.is_empty() {
        return;
    }
    let path = archive_path(inbox_path);
    if let Ok(meta) = fs::metadata(&path) {
        if meta.len() > ARCHIVE_MAX_BYTES {
            let _ = fs::rename(&path, inbox_path.with_file_name(".updates.jsonl.old"));
        }
    }
    let Ok(mut file) = fs::OpenOptions::new().create(true).append(true).open(&path) else {
        return;
    };
    for update in updates {
        if let Ok(line) = serde_json::to_string(update) {
            use std::io::Write as _;
            let _ = writeln!(file, "{}", line);
        }
    }
}

// 裁剪 seen 窗口：超过 SEEN_WINDOW 时丢弃最旧（最小）的 update_id。
fn trim_seen(state: &mut InboxState) {
    if state.seen.len() <= SEEN_WINDOW {
        return;
    }
    let mut ids: Vec<i64> = state.seen.iter().copied().collect();
    ids.sort_unstable();
    let drop_count = ids.len() - SEEN_WINDOW;
    for id in &ids[..drop_count] {
        state.seen.remove(id);
    }
}

// 原子写收件箱状态（tmp + rename）；失败返回 false。
fn flush_locked(path: &Path, state: &InboxState) -> bool {
    let mut sorted_seen: Vec<i64> = state.seen.iter().copied().collect();
    sorted_seen.sort_unstable();
    let body = json!({
        "offset": state.offset,
        "pending": state.pending,
        "seen": sorted_seen,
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
    fn seen_window_is_bounded_and_sorted() {
        let dir = fresh_dir("window");
        let inbox = UpdateInbox::load(&dir);
        // 分批记录超过窗口数量的 update（窗口 1000，记录 1500 个）。
        let total = SEEN_WINDOW as i64 + 500;
        let mut next = 1i64;
        while next <= total {
            let end = (next + 99).min(total + 1);
            let batch: Vec<Value> = (next..end)
                .map(|id| json!({"update_id": id, "message": {}}))
                .collect();
            assert!(inbox.record(&batch));
            next = end;
        }
        // 落盘的 seen 数组应被裁剪到窗口大小，且升序排序。
        let text = fs::read_to_string(dir.join(".inbox.json")).unwrap();
        let parsed: Value = serde_json::from_str(&text).unwrap();
        let seen = parsed["seen"].as_array().unwrap();
        assert_eq!(seen.len(), SEEN_WINDOW);
        let ids: Vec<i64> = seen.iter().map(|v| v.as_i64().unwrap()).collect();
        assert!(ids.windows(2).all(|w| w[0] < w[1]), "seen 应按升序排列");
        assert_eq!(*ids.last().unwrap(), total);
        // offset = max_seen + 1 仍成立。
        assert_eq!(parsed["offset"].as_i64().unwrap(), total + 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn payload_archive_appends_raw_updates() {
        let dir = fresh_dir("archive");
        let inbox = UpdateInbox::load(&dir);
        let updates = vec![json!({"update_id": 1, "message": {"message_id": 7, "chat": {"id": -100}}})];
        assert!(inbox.record(&updates));
        let archive = fs::read_to_string(dir.join(".updates.jsonl")).unwrap();
        let line: Value = serde_json::from_str(archive.lines().next().unwrap()).unwrap();
        assert_eq!(line["update_id"], 1);
        assert_eq!(line["message"]["message_id"], 7);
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
