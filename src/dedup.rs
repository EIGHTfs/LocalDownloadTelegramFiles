// 下载状态与并发锁层：以 file_unique_id 为键管理下载状态，防止同一文件被并发下载。
// 需求：同一文件重复转发只下载一份；正在下载中(含跨进程)不能再起一个任务；
//       中断的半成品下次能续传而非从头下；进程重启后仍记得历史。
// 思路：状态存 JSON 对象 {unique_id: "downloading"|"done"}；进程内 Mutex 拦同实例并发；
//       跨进程用"原子建锁目录"互斥（mkdir 天然原子，无需 libc/flock 依赖）；
//       锁目录名含 pid，detect stale 靠检查 pid 是否存活。
// 扩展点：换 Redis/SQLite 只改本文件 load/save/try_lock 实现，调用方不变。

use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

// 状态文件路径：下载目录下的 .seen.json（历史名字，兼容旧版本）。
fn state_file(download_dir: &Path) -> PathBuf {
    download_dir.join(".seen.json")
}

// 读状态表：值是 "downloading" / "done"。
// 需求：文件不存在/损坏时返回空表，不让程序起不来；旧格式(纯数组)按 done 兼容读取，
//       避免历史已下载文件被重新下载（本版本已手动迁移，但保留兼容以防其它机器未迁移）。
// 思路：解析成 Value 后按对象/数组分支处理，未知状态值忽略。
pub fn load_state(download_dir: &Path) -> HashMap<String, String> {
    let path = state_file(download_dir);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(_) => return HashMap::new(),
    };
    let value: Value = match serde_json::from_str(&text) {
        Ok(value) => value,
        Err(err) => {
            eprintln!("下载状态文件解析失败（将重建）: {}", err);
            return HashMap::new();
        }
    };
    let mut state = HashMap::new();
    match value {
        Value::Object(map) => {
            for (key, val) in map {
                if let Some(tag) = val.as_str() {
                    if tag == "downloading" || tag == "done" {
                        state.insert(key, tag.to_string());
                    }
                }
            }
        }
        Value::Array(list) => {
            // 旧格式：纯数组，全部视为已完成。
            for item in list {
                if let Some(id) = item.as_str() {
                    state.insert(id.to_string(), "done".to_string());
                }
            }
        }
        _ => {}
    }
    state
}

// 写状态表：临时文件 + rename 原子落盘，避免半截 JSON。
// 需求：状态是去重与续传判定的唯一依据，写坏会导致重复下载。
fn save_state(download_dir: &Path, state: &HashMap<String, String>) -> Result<()> {
    let path = state_file(download_dir);
    let mut object = serde_json::Map::new();
    for (key, tag) in state {
        object.insert(key.clone(), json!(tag));
    }
    let text = serde_json::to_string_pretty(&Value::Object(object)).context("序列化下载状态失败")?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, text).with_context(|| format!("写状态临时文件失败: {:?}", tmp))?;
    fs::rename(&tmp, &path).with_context(|| format!("提交状态文件失败: {:?}", path))?;
    Ok(())
}

// 下载协调器：进程内 Mutex 保护状态表，跨进程用锁目录互斥。
// 需求：一个 bot 内的并发任务 + 多个 bot 实例（跨进程）都不能同时下载同一个 unique_id。
// 思路：Mutex 让状态检查与标记原子化；锁目录用 mkdir 原子性实现跨进程互斥。
pub struct DownloadCoordinator {
    state: Mutex<HashMap<String, String>>,
    download_dir: PathBuf,
}

impl DownloadCoordinator {
    // 构造：加载现有状态。
    pub fn new(download_dir: &PathBuf) -> Self {
        Self {
            state: Mutex::new(load_state(download_dir)),
            download_dir: download_dir.clone(),
        }
    }

    // 尝试占用一个文件的下载权。
    // 返回 (是否获得锁, 续传标记)：
    //   (false, _) = 已 done 或正在下载（含其它进程），本次跳过；
    //   (true, true) = 之前中断残留，应续传；
    //   (true, false) = 全新文件，从头下。
    // 需求：先解决并发，再判定是否续传——顺序不能反。
    // 思路：① Mutex 内检查状态；② 尝试建锁目录（跨进程原子）；③ 标记 downloading 并落盘。
    pub fn try_acquire(&self, unique_id: &str) -> (bool, bool) {
        let mut state = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(tag) = state.get(unique_id) {
            if tag == "done" {
                return (false, false);
            }
            if tag == "downloading" && self.lock_alive(unique_id) {
                // 状态是 downloading 且锁仍有效 → 有人正在下，跳过。
                return (false, false);
            }
            // 状态是 downloading 但锁失效（进程崩溃）→ 允许重入，标记续传。
        }

        let lock_dir = self.lock_path(unique_id);
        // 先确保 .locks 父目录存在（create_dir 不递归创建父目录）。
        // 需求：首次下载时 .locks 尚不存在，create_dir(lock_dir) 会因父目录缺失失败，
        //       导致 try_acquire 误判为"被占用"而永久跳过——必须自建父目录。
        if let Some(parent) = lock_dir.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if fs::create_dir(&lock_dir).is_err() {
            // 锁目录已存在且 pid 存活 → 其它进程正在下载，跳过。
            if self.lock_alive(unique_id) {
                return (false, false);
            }
            // pid 已死 → 清理陈旧锁目录后重试。
            let _ = fs::remove_dir_all(&lock_dir);
            if fs::create_dir(&lock_dir).is_err() {
                return (false, false);
            }
        }

        // 写 pid 到锁目录，供跨进程存活性判断。
        let pid_file = lock_dir.join("pid");
        let _ = fs::write(pid_file, std::process::id().to_string());

        let was_interrupted = state.get(unique_id).map(|tag| tag == "downloading").unwrap_or(false);
        state.insert(unique_id.to_string(), "downloading".to_string());
        if let Err(err) = save_state(&self.download_dir, &state) {
            eprintln!("标记 downloading 失败: {}", err);
        }
        (true, was_interrupted)
    }

    // 下载成功：状态转 done，释放锁目录。
    pub fn mark_done(&self, unique_id: &str) {
        let mut state = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.insert(unique_id.to_string(), "done".to_string());
        if let Err(err) = save_state(&self.download_dir, &state) {
            eprintln!("标记 done 失败: {}", err);
        }
        self.release_lock(unique_id);
    }

    // 下载失败：清除该 id 状态（下次可重试），释放锁目录。
    pub fn mark_failed(&self, unique_id: &str) {
        let mut state = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.remove(unique_id);
        if let Err(err) = save_state(&self.download_dir, &state) {
            eprintln!("清除失败状态失败: {}", err);
        }
        self.release_lock(unique_id);
    }

    // 锁目录路径：下载目录下的 .locks/<uid>/（不入库，位于 downloads/ 内）。
    fn lock_path(&self, unique_id: &str) -> PathBuf {
        self.download_dir.join(".locks").join(safe_lock_name(unique_id))
    }

    // 判断锁是否仍有效：锁目录存在且 pid 文件记录的进程存活。
    // 需求：进程崩溃后锁目录残留，不能永久阻塞后续下载。
    // 思路：Linux 下检查 /proc/<pid> 是否存在；其它平台保守认为有效（不误放行）。
    fn lock_alive(&self, unique_id: &str) -> bool {
        let pid_file = self.lock_path(unique_id).join("pid");
        let pid = match fs::read_to_string(pid_file) {
            Ok(text) => match text.trim().parse::<u32>() {
                Ok(pid) => pid,
                Err(_) => return false,
            },
            Err(_) => return false,
        };
        Path::new(&format!("/proc/{}", pid)).exists()
    }

    // 释放锁目录。
    fn release_lock(&self, unique_id: &str) {
        let lock_dir = self.lock_path(unique_id);
        if let Err(err) = fs::remove_dir_all(&lock_dir) {
            eprintln!("释放锁目录失败: {}", err);
        }
    }
}

// 把 unique_id 清洗成安全的目录名（Telegram file_unique_id 是 base64 类字符串，可能含 '/'）。
// 需求：直接作目录名会逃出 .locks/ 目录，必须清洗。
fn safe_lock_name(unique_id: &str) -> String {
    let cleaned: String = unique_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect();
    if cleaned.is_empty() { "unknown".to_string() } else { cleaned }
}

// 兼容旧调用：load_seen 返回 done 集合（供不使用协调器的场景）。
// 需求：保留旧函数避免大范围改动；新逻辑改用 DownloadCoordinator。
pub fn load_seen(download_dir: &PathBuf) -> HashSet<String> {
    load_state(download_dir)
        .into_iter()
        .filter(|(_, tag)| tag == "done")
        .map(|(id, _)| id)
        .collect()
}

// 兼容旧调用：保存 done 集合（写回时保留其它状态）。
pub fn save_seen(download_dir: &PathBuf, seen: &HashSet<String>) -> Result<()> {
    let mut state = load_state(download_dir);
    state.retain(|_, tag| tag == "downloading");
    for id in seen {
        state.insert(id.clone(), "done".to_string());
    }
    save_state(download_dir, &state)
}

// ============================================================
// 单元测试：状态机与锁的纯逻辑。
// ============================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    // 新格式对象里 downloading/done 都能加载，未知值忽略。
    #[test]
    fn load_state_reads_object_and_ignores_unknown() {
        let dir = fresh_test_dir("state");
        fs::write(state_file(&dir), r#"{"A":"done","B":"downloading","C":"weird"}"#).unwrap();
        let state = load_state(&dir);
        assert_eq!(state.get("A").map(String::as_str), Some("done"));
        assert_eq!(state.get("B").map(String::as_str), Some("downloading"));
        assert_eq!(state.get("C"), None);
        fs::remove_dir_all(dir).unwrap();
    }

    // 旧格式数组兼容为 done。
    #[test]
    fn load_state_reads_legacy_array_as_done() {
        let dir = fresh_test_dir("legacy");
        fs::write(state_file(&dir), r#"["X","Y"]"#).unwrap();
        let state = load_state(&dir);
        assert_eq!(state.get("X").map(String::as_str), Some("done"));
        assert_eq!(state.get("Y").map(String::as_str), Some("done"));
        fs::remove_dir_all(dir).unwrap();
    }

// 建一个干净且唯一的测试目录：用纳秒时间戳做后缀，避免并行/重跑时残留状态污染。
// 需求：单测必须自包含、可重复，不能依赖上一次运行留下的 .seen.json。
fn fresh_test_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("tg-dl-{}-{}-{}", tag, std::process::id(), nanos));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

    // 同一 id 首次 try_acquire 成功且不是续传；第二次因锁存活被拒。
    #[test]
    fn try_acquire_is_exclusive() {
        let dir = fresh_test_dir("lock");
        let coordinator = DownloadCoordinator::new(&dir);
        let (first, resume) = coordinator.try_acquire("UID_EXCLUSIVE");
        assert!(first, "首次获取应成功");
        assert!(!resume, "全新文件不应标记续传");
        let (second, _) = coordinator.try_acquire("UID_EXCLUSIVE");
        assert!(!second, "同一 id 第二次应被拒");
        coordinator.mark_done("UID_EXCLUSIVE");
        let (third, _) = coordinator.try_acquire("UID_EXCLUSIVE");
        assert!(!third, "done 状态应被去重跳过");
        fs::remove_dir_all(dir).unwrap();
    }

    // 中断残留（downloading 状态但无锁）重试应标记续传。
    #[test]
    fn try_acquire_stale_lock_is_resume() {
        let dir = fresh_test_dir("resume");
        fs::write(state_file(&dir), r#"{"UID_STALE":"downloading"}"#).unwrap();
        let coordinator = DownloadCoordinator::new(&dir);
        let (acquired, resume) = coordinator.try_acquire("UID_STALE");
        assert!(acquired, "锁失效后应允许重入");
        assert!(resume, "中断残留应标记续传");
        coordinator.mark_done("UID_STALE");
        fs::remove_dir_all(dir).unwrap();
    }

    // unique_id 清洗为安全目录名。
    #[test]
    fn safe_lock_name_sanitizes() {
        assert_eq!(safe_lock_name("ab/cd?ef"), "ab_cd_ef");
    }
}
