// 状态回复待删清单：把 30 秒自毁任务登记到磁盘，bot 重启后可按 delete_at 恢复。
// 需求意图：纯内存定时删除在进程重启后会丢失待删消息，群聊里残留临时状态回复；
//           这里用一份小 JSON 文件做持久化，写入走临时文件 + rename 原子替换，读取遇到坏文件按空表处理。
// 设计约束：模块自带全局 store（OnceLock），send_ephemeral_status 的既有调用点无需传参改造；
//           所有读写都在 Mutex 内完成，避免并发 add/remove 互相覆盖。

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

// 状态文件名：固定在配置目录下，真实文件由 .gitignore 排除，不入库。

// 单条待删记录：chat_id + message_id 唯一定位一条 Telegram 消息，delete_at 为到期 unix 秒。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingDelete {
    pub chat_id: i64,
    pub message_id: i64,
    pub delete_at: i64,
}

// 待删清单存储：内存态与磁盘态一一对应，每次 add/remove 都原子落盘。
// 需求意图：bot 主循环与多个 spawn 任务都会改这份清单，Mutex 保证同一时刻只有一个写者；
//           进程重启后由 new_default() 重新 load，未到期记录继续排队删除。
pub struct PendingDeleteStore {
    path: PathBuf,
    entries: Mutex<Vec<PendingDelete>>,
}

impl PendingDeleteStore {
    // 用显式配置目录构造 store，测试用它隔离临时路径。
    pub fn new(config_dir: &Path) -> Self {
        Self {
            path: crate::storage::state_path_for(config_dir),
            entries: Mutex::new(Vec::new()),
        }
    }

    // 默认 store：配置目录可用 PENDING_DELETES_CONFIG_DIR 覆盖，未设置时用 ./config。
    // 需求意图：部署环境可能把配置放在别的目录，用环境变量避免代码写死路径；
    //           OnceLock 保证整个进程只有一个实例，所有调用点共享同一份 Mutex。
    pub fn new_default() -> Self {
        Self {
            path: crate::storage::global_state_path(),
            entries: Mutex::new(Vec::new()),
        }
    }

    // 全局共享 store：send_ephemeral_status 与 main 的启动恢复共用。
    pub fn global() -> &'static Self {
        static GLOBAL: std::sync::OnceLock<PendingDeleteStore> = std::sync::OnceLock::new();
        GLOBAL.get_or_init(PendingDeleteStore::new_default)
    }

    // 暴露文件路径，便于日志定位与测试核对。
    pub fn path(&self) -> &Path {
        &self.path
    }

    // 从磁盘加载：不存在/损坏/结构异常都按空表处理，并丢弃已到期条目。
    // 需求意图：坏文件不能让 bot 启动失败；过期条目无需再排队删除，load 时直接过滤掉。
    pub fn load(&self) -> Result<Vec<PendingDelete>> {
        let loaded = read_pending_deletes(&self.path)?;
        let mut guard = self.entries.lock().expect("pending delete store mutex poisoned");
        *guard = loaded;
        Ok(guard.clone())
    }

    // 返回当前未删除条目快照（已按 load 过滤过期；运行期新增的都由 add 写入）。
    pub fn list(&self) -> Vec<PendingDelete> {
        let guard = self.entries.lock().expect("pending delete store mutex poisoned");
        guard.clone()
    }

    // 登记一条待删记录并立即原子落盘。
    // 需求意图：发消息成功后立刻登记，重启窗口内也不会漏删；同键重复 add 覆盖旧记录。
    pub fn add(&self, entry: PendingDelete) -> Result<()> {
        let mut guard = self.entries.lock().expect("pending delete store mutex poisoned");
        guard.retain(|existing| {
            existing.chat_id != entry.chat_id || existing.message_id != entry.message_id
        });
        guard.push(entry);
        write_pending_deletes_atomic(&self.path, &guard)
    }

    // 把一条待删记录改期到 now+delay_secs 并原子落盘（复用 add 的同键覆盖语义）。
    // 需求意图：删除因网络瞬断失败时保留记录并给出下次重试窗口；
    //           改期后 delete_at 在未来，load() 不会把它当过期条目过滤掉。
    pub fn reschedule(&self, chat_id: i64, message_id: i64, delay_secs: i64) -> Result<()> {
        let exists = self
            .entries
            .lock()
            .expect("pending delete store mutex poisoned")
            .iter()
            .any(|entry| entry.chat_id == chat_id && entry.message_id == message_id);
        if !exists {
            return Ok(());
        }
        self.add(PendingDelete {
            chat_id,
            message_id,
            delete_at: now_unix_secs() + delay_secs,
        })
    }


    // 需求意图：删除成功与"消息已不存在"都必须移除，避免重启恢复时反复尝试同一条消息。
    pub fn remove(&self, chat_id: i64, message_id: i64) -> Result<()> {
        let mut guard = self.entries.lock().expect("pending delete store mutex poisoned");
        guard.retain(|existing| {
            existing.chat_id != chat_id || existing.message_id != message_id
        });
        write_pending_deletes_atomic(&self.path, &guard)
    }
}

// 当前 unix 秒：delete_at 统一用它计算，避免各调用点各自取时钟产生偏差。
pub fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

// 读取 JSON 数组，跳过坏项并过滤已过期条目（delete_at <= now）。
// 需求意图：单条坏记录不应让整个清单失效，跳过即可；过期条目恢复时已无意义。
fn read_pending_deletes(path: &Path) -> Result<Vec<PendingDelete>> {
    let Some(parsed) =
        crate::storage::load_section::<serde_json::Value>(path, crate::storage::SECTION_PENDING_DELETES)
    else {
        return Ok(Vec::new());
    };
    let Some(array) = parsed.as_array() else {
        return Ok(Vec::new());
    };
    let now = now_unix_secs();
    let mut result = Vec::new();
    for item in array {
        match serde_json::from_value::<PendingDelete>(item.clone()) {
            Ok(entry) if entry.delete_at > now => result.push(entry),
            Ok(_) => {}
            Err(err) => tracing::warn!(error = %err, ?path, "待删清单含非法条目，跳过"),
        }
    }
    Ok(result)
}

// 原子写：同目录临时文件 + rename，崩溃时不会留下半截 JSON。
// 需求意图：add/remove 都很频繁，写入必须不破坏已有状态；临时文件名带进程 id 降低碰撞概率。
fn write_pending_deletes_atomic(path: &Path, entries: &[PendingDelete]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("无法创建待删清单配置目录 {:?}", parent))?;
    }
    crate::storage::save_section(path, crate::storage::SECTION_PENDING_DELETES, entries)
        .with_context(|| format!("原子替换待删清单文件失败: {:?}", path))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_store(tag: &str) -> (PendingDeleteStore, PathBuf) {
        let dir = std::env::temp_dir().join(format!("tg-pdel-{}-{}", tag, std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = crate::storage::state_path_for(&dir);
        (PendingDeleteStore::new(&dir), path)
    }

    #[test]
    fn reschedule_keeps_entry_in_future_window() {
        let (store, path) = temp_store("resched");
        let now = now_unix_secs();
        // 已过期记录：load 会过滤，先用 add 写入一个未来值再 reschedule 到未来。
        store.add(PendingDelete { chat_id: -100, message_id: 7, delete_at: now + 10 }).unwrap();
        store.reschedule(-100, 7, 60).unwrap();
        let entries = store.load().unwrap();
        assert_eq!(entries.len(), 1, "改期后记录必须保留");
        assert_eq!(entries[0].chat_id, -100);
        assert_eq!(entries[0].message_id, 7);
        assert!(entries[0].delete_at > now, "改期后 delete_at 必须在未来，不能被 load 过滤");
        // 确认磁盘上也保留（重启恢复能捞到）
        let raw = fs::read_to_string(&path).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed["pending_deletes"].as_array().unwrap().len(), 1);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn reschedule_missing_entry_is_noop() {
        let (store, _path) = temp_store("noop");
        store.reschedule(-100, 999, 60).unwrap();
        assert!(store.load().unwrap().is_empty());
    }
}
