// 统一的状态持久化入口：所有 JSON 状态文件的读写都走这里。
// 需求：此前四处各写各的（fs::write + rename），无全局写锁、无 fsync，并发/崩溃时可能覆盖或丢。
// 思路：
//  - 单写者：全局写锁串行化所有状态文件写入（一个进程内任意时刻只有一个写者在写）；
//  - 原子写：临时文件写入 → sync_all(fsync) → rename 替换 → 尽力 fsync 目录；
//  - 写失败直接返回错误，由调用方决定回退，绝不留半截内容。

use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::sync::Mutex;

// 全局写锁：串行化所有状态文件写入，避免并发覆盖（单写者模型）。
static WRITE_LOCK: Mutex<()> = Mutex::new(());

// 原子写一段文本（JSON 等）。单写者 + fsync + rename。
pub fn write_text_atomic(path: &Path, text: &str) -> std::io::Result<()> {
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    write_bytes_locked(path, text.as_bytes())
}

// 原子写 JSON Value。
pub fn write_json_atomic(path: &Path, value: &serde_json::Value) -> std::io::Result<()> {
    let text = serde_json::to_string(value)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    write_text_atomic(path, &text)
}

// 已经持有写锁的内部实现：写临时文件 → fsync 文件 → rename → fsync 目录（尽力）。
fn write_bytes_locked(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = {
        let mut name = path.as_os_str().to_os_string();
        name.push(".tmp");
        std::path::PathBuf::from(name)
    };
    {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        // fsync：确保内容真正落到磁盘后再 rename（防崩溃后 rename 生效但内容缺失）。
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    // 尽力 fsync 目录（部分文件系统不支持，忽略失败）。
    if let Some(dir) = path.parent() {
        if let Ok(dir_file) = fs::File::open(dir) {
            let _ = dir_file.sync_all();
        }
    }
    Ok(())
}

// ============================================================
// 统一状态文件：<download_dir>/state.json，顶层按 section 分节：
//   { "tasks": {...}, "inbox": {...}, "dedup": {...}, "switches": {...}, "pending_deletes": [...] }
// 需求：此前 5 个状态文件各写各的（.seen.json/.inbox.json/config/*.json），来源分散难对齐；
//       现在全部收进一个文件，写仍走全局写锁；save_section 读-改-写保留其它分节。
// ============================================================

pub const STATE_FILE_NAME: &str = "state.json";

// C4 前缀式 key：一个 key 自解释归属，不依赖"分节"这个隐含上下文。
// 实施取舍：每分节一个前缀 key（内部仍是 map），而非每条记录一个 key——
// 存量 1451 task，逐条 key 会让每次保存 O(N²) 读改写整个文件（性能灾难）。
pub const KEY_TASKS: &str = "task:items";
pub const KEY_INBOX: &str = "state:inbox";
pub const KEY_DEDUP: &str = "state:dedup";
pub const KEY_SWITCHES: &str = "state:switches";
pub const KEY_DELETES: &str = "state:deletes";

// 旧分节名：仅供迁移脚本读取旧 state.json 用；运行时代码在 Step7 切换前仍用 SECTION_* 别名。
pub const LEGACY_SECTION_TASKS: &str = "tasks";
pub const LEGACY_SECTION_INBOX: &str = "inbox";
pub const LEGACY_SECTION_DEDUP: &str = "dedup";

// SECTION_* 别名：Step7 完成切换前，运行时调用点继续用这些名字（值 = 旧分节名）。
// Step7 会把调用点改成 KEY_* 并删除这些别名。
pub const SECTION_TASKS: &str = LEGACY_SECTION_TASKS;
pub const SECTION_INBOX: &str = LEGACY_SECTION_INBOX;
pub const SECTION_DEDUP: &str = LEGACY_SECTION_DEDUP;
pub const SECTION_SWITCHES: &str = "switches";
pub const SECTION_PENDING_DELETES: &str = "pending_deletes";

// 全局状态目录：main 启动时设置（=download_dir）；PendingDeleteStore::global 等
// 没有配置上下文的调用点通过 global_state_path() 取统一 state.json 路径。
static GLOBAL_STATE_DIR: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

pub fn set_state_dir(dir: std::path::PathBuf) {
    let _ = GLOBAL_STATE_DIR.set(dir);
}

pub fn global_state_path() -> std::path::PathBuf {
    let dir = GLOBAL_STATE_DIR
        .get()
        .cloned()
        .unwrap_or_else(|| std::path::PathBuf::from("./downloads"));
    state_path_for(&dir)
}

// 状态文件路径（下载目录下）。
pub fn state_path_for(dir: &Path) -> std::path::PathBuf {
    dir.join(STATE_FILE_NAME)
}

// 读取某分节；文件/分节不存在或损坏 → None。
pub fn load_section<T: serde::de::DeserializeOwned>(
    state_path: &Path,
    section: &str,
) -> Option<T> {
    let text = fs::read_to_string(state_path).ok()?;
    let root: serde_json::Value = serde_json::from_str(&text).ok()?;
    serde_json::from_value(root.get(section)?.clone()).ok()
}

// 写入某分节：全局写锁内读-改-写整个状态文件（保留其它分节），原子写落盘。
pub fn save_section<T: serde::Serialize + ?Sized>(
    state_path: &Path,
    section: &str,
    value: &T,
) -> std::io::Result<()> {
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    let mut root: serde_json::Map<String, serde_json::Value> = fs::read_to_string(state_path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default();
    let section_value = serde_json::to_value(value)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    root.insert(section.to_string(), section_value);
    let text = serde_json::to_string(&serde_json::Value::Object(root))
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    write_bytes_locked(state_path, text.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn write_json_atomic_writes_and_leaves_no_tmp() {
        let dir = std::env::temp_dir().join(format!(
            "tg-dl-storage-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        write_json_atomic(&path, &json!({"a": 1, "b": "x"})).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["a"], 1);
        assert_eq!(parsed["b"], "x");
        // 无残留 tmp
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "不应残留 .tmp 文件");
        fs::remove_dir_all(&dir).unwrap();
    }
}
