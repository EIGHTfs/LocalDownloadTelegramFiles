// 下载状态与并发锁层：以 file_unique_id 为键管理下载状态，防止同一文件被并发下载，
// 并在进程重启后能自动恢复未完成的下载（无需用户重新转发）。
// 需求：同一文件重复转发只下载一份；正在下载中(含跨进程)不能再起一个任务；
//       中断的半成品下次能续传而非从头下；崩溃重启后 bot 自己恢复 downloading 的任务。
// 思路：状态存 JSON：done 项为字符串 "done"，downloading 项为含完整上下文的对象；
//       进程内 Mutex 拦同实例并发；跨进程用"原子建锁目录"互斥；
//       半成品用 .part 后缀，成功才 rename 为最终名，状态与文件系统双重印证。

use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

// 一个未完成下载任务的完整上下文（重启恢复所需）。
// 需求：重启后要重建下载，必须知道 file_id/message_id/文件名/保存路径/唯一键。
// 思路：全部存在状态表里，不依赖内存；file_id 可能过期，但 message_id + 公开群 username
//       可拼 t.me 链接走解析站，所以两者都存。
#[derive(Clone, Debug)]
pub struct PendingTask {
    pub file_id: String,
    pub file_unique_id: String,
    pub message_id: i64,
    pub name: String,
    pub save_path: String,
}

// 状态文件路径：下载目录下的 .seen.json（历史名字，兼容旧版本）。
fn state_file(download_dir: &Path) -> PathBuf {
    download_dir.join(".seen.json")
}

// 读状态：返回 (done 集合, downloading 任务表)。
// 需求：兼容三种历史格式——纯数组(全 done)、{uid:"done"}、{uid:"downloading"} 对象。
// 思路：逐项判断值的类型：字符串按 tag 处理，对象按 PendingTask 解析。
pub fn load_state(download_dir: &Path) -> (HashSet<String>, HashMap<String, PendingTask>) {
    let path = state_file(download_dir);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(_) => return (HashSet::new(), HashMap::new()),
    };
    let value: Value = match serde_json::from_str(&text) {
        Ok(value) => value,
        Err(err) => {
            eprintln!("下载状态文件解析失败（将重建）: {}", err);
            return (HashSet::new(), HashMap::new());
        }
    };
    let mut done = HashSet::new();
    let mut pending = HashMap::new();
    match value {
        Value::Array(list) => {
            for item in list {
                if let Some(id) = item.as_str() {
                    done.insert(id.to_string());
                }
            }
        }
        Value::Object(map) => {
            for (key, val) in map {
                match val {
                    Value::String(tag) if tag == "done" => { done.insert(key); }
                    Value::String(tag) if tag == "downloading" => {
                        // 旧格式只有 tag 没有上下文：无法恢复，丢弃（.part 兜底会处理）。
                        eprintln!("状态 {} 是无上下文的旧 downloading 记录，将由 .part 兜底恢复", key);
                    }
                    Value::Object(_) => {
                        if let Some(task) = parse_pending(&val) {
                            pending.insert(key, task);
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    (done, pending)
}

// 从 JSON 对象解析 PendingTask；字段不全返回 None（不编造默认值）。
fn parse_pending(value: &Value) -> Option<PendingTask> {
    if value.get("status")?.as_str()? != "downloading" { return None; }
    Some(PendingTask {
        file_id: value.get("file_id")?.as_str()?.to_string(),
        file_unique_id: value.get("file_unique_id")?.as_str()?.to_string(),
        message_id: value.get("message_id")?.as_i64()?,
        name: value.get("name")?.as_str()?.to_string(),
        save_path: value.get("save_path")?.as_str()?.to_string(),
    })
}

// 写状态：done 为字符串，pending 为对象；临时文件 + rename 原子落盘。
fn save_state(
    download_dir: &Path,
    done: &HashSet<String>,
    pending: &HashMap<String, PendingTask>,
) -> Result<()> {
    let path = state_file(download_dir);
    let mut object = serde_json::Map::new();
    for id in done {
        object.insert(id.clone(), json!("done"));
    }
    for (uid, task) in pending {
        object.insert(uid.clone(), json!({
            "status": "downloading",
            "file_id": task.file_id,
            "file_unique_id": task.file_unique_id,
            "message_id": task.message_id,
            "name": task.name,
            "save_path": task.save_path,
        }));
    }
    let text = serde_json::to_string_pretty(&Value::Object(object)).context("序列化下载状态失败")?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, text).with_context(|| format!("写状态临时文件失败: {:?}", tmp))?;
    fs::rename(&tmp, &path).with_context(|| format!("提交状态文件失败: {:?}", path))?;
    Ok(())
}

// 下载协调器：进程内 Mutex 保护状态，跨进程用锁目录互斥。
pub struct DownloadCoordinator {
    done: Mutex<HashSet<String>>,
    pending: Mutex<HashMap<String, PendingTask>>,
    download_dir: PathBuf,
}

impl DownloadCoordinator {
    pub fn new(download_dir: &PathBuf) -> Self {
        let (done, pending) = load_state(download_dir);
        Self {
            done: Mutex::new(done),
            pending: Mutex::new(pending),
            download_dir: download_dir.clone(),
        }
    }

    // 启动时取出所有未完成、且锁无效（进程崩溃残留）的任务，供自动恢复。
    // 需求：重启后 bot 自己续传，不用用户重新转发。
    // 思路：过滤 pending 中锁已失效的项（锁有效说明别的进程还在下，不能抢）。
    pub fn recoverable_tasks(&self) -> Vec<PendingTask> {
        let pending = self.pending.lock().ok().map(|g| g.clone()).unwrap_or_default();
        pending
            .into_values()
            .filter(|task| !self.lock_alive(&task.file_unique_id))
            .collect()
    }

    // 尝试占用下载权，并记录完整上下文。
    // 返回 (是否获得锁, 续传标记)。
    pub fn try_acquire(&self, task: &PendingTask) -> (bool, bool) {
        let uid = &task.file_unique_id;
        {
            let done = self.done.lock().ok().map(|g| g.clone()).unwrap_or_default();
            if done.contains(uid) { return (false, false); }
        }
        {
            let pending = self.pending.lock().ok().map(|g| g.clone()).unwrap_or_default();
            if pending.contains_key(uid) && self.lock_alive(uid) {
                return (false, false);
            }
        }

        let lock_dir = self.lock_path(uid);
        if let Some(parent) = lock_dir.parent() { let _ = fs::create_dir_all(parent); }
        if fs::create_dir(&lock_dir).is_err() {
            if self.lock_alive(uid) { return (false, false); }
            let _ = fs::remove_dir_all(&lock_dir);
            if fs::create_dir(&lock_dir).is_err() { return (false, false); }
        }
        let _ = fs::write(lock_dir.join("pid"), std::process::id().to_string());

        let was_interrupted = {
            let pending = self.pending.lock().ok().map(|g| g.clone()).unwrap_or_default();
            let p = pending.contains_key(uid);
            let mut pending_mut = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending_mut.insert(uid.clone(), task.clone());
            p
        };
        self.flush();
        (true, was_interrupted)
    }

    // 下载成功：转 done、清 pending、释放锁。
    pub fn mark_done(&self, uid: &str) {
        {
            let mut done = self.done.lock().unwrap_or_else(|e| e.into_inner());
            done.insert(uid.to_string());
        }
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.remove(uid);
        }
        self.flush();
        self.release_lock(uid);
    }

    // 下载失败：清 pending（下次可重试）、释放锁。
    pub fn mark_failed(&self, uid: &str) {
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.remove(uid);
        }
        self.flush();
        self.release_lock(uid);
    }

    // 落盘当前状态。
    fn flush(&self) {
        let done = self.done.lock().ok().map(|g| g.clone()).unwrap_or_default();
        let pending = self.pending.lock().ok().map(|g| g.clone()).unwrap_or_default();
        if let Err(err) = save_state(&self.download_dir, &done, &pending) {
            eprintln!("保存下载状态失败: {}", err);
        }
    }

    fn lock_path(&self, uid: &str) -> PathBuf {
        self.download_dir.join(".locks").join(safe_lock_name(uid))
    }

    // 锁是否有效：pid 文件记录的进程仍存活（/proc/<pid> 存在）。
    fn lock_alive(&self, uid: &str) -> bool {
        let pid_file = self.lock_path(uid).join("pid");
        let pid = match fs::read_to_string(pid_file) {
            Ok(text) => match text.trim().parse::<u32>() { Ok(pid) => pid, Err(_) => return false },
            Err(_) => return false,
        };
        Path::new(&format!("/proc/{}", pid)).exists()
    }

    fn release_lock(&self, uid: &str) {
        let _ = fs::remove_dir_all(self.lock_path(uid));
    }
}

// 清洗 unique_id 为安全目录名。
fn safe_lock_name(uid: &str) -> String {
    let cleaned: String = uid.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect();
    if cleaned.is_empty() { "unknown".to_string() } else { cleaned }
}

// .part 文件兜底：扫描下载目录里的 *.part，生成可恢复的 PendingTask 骨架。
// 需求：状态表丢失/损坏时，仍能从半成品文件恢复（但没有 message_id，无法换站，只能原直链续传）。
// 思路：.part 文件名去掉后缀 = 目标文件名；按目录结构推断来源；unique_id 无法反推，用文件名 hash 代替。
pub fn scan_part_files(download_dir: &Path) -> Vec<PathBuf> {
    let mut result = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if path.file_name().and_then(|n| n.to_str()) == Some(".trash") { continue; }
                    walk(&path, out);
                } else if path.extension().and_then(|e| e.to_str()) == Some("part") {
                    out.push(path);
                }
            }
        }
    }
    walk(download_dir, &mut result);
    result
}

// ============================================================
// 单元测试：状态机与锁的纯逻辑。
// ============================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn fresh_test_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("tg-dl-{}-{}-{}", tag, std::process::id(), nanos));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn sample_task(uid: &str) -> PendingTask {
        PendingTask {
            file_id: "FID1".to_string(),
            file_unique_id: uid.to_string(),
            message_id: 36,
            name: "a.zip".to_string(),
            save_path: "downloads/a.zip".to_string(),
        }
    }

    // 新格式：done 字符串 + downloading 对象都能正确加载。
    #[test]
    fn load_state_reads_done_and_pending() {
        let dir = fresh_test_dir("state");
        fs::write(state_file(&dir), r#"{"UID_DONE":"done","UID_PEND":{"status":"downloading","file_id":"F","file_unique_id":"UID_PEND","message_id":9,"name":"n.zip","save_path":"p"}}"#).unwrap();
        let (done, pending) = load_state(&dir);
        assert!(done.contains("UID_DONE"));
        let task = pending.get("UID_PEND").expect("pending 应加载");
        assert_eq!(task.message_id, 9);
        assert_eq!(task.name, "n.zip");
        fs::remove_dir_all(dir).unwrap();
    }

    // 旧格式纯数组兼容为 done。
    #[test]
    fn load_state_reads_legacy_array_as_done() {
        let dir = fresh_test_dir("legacy");
        fs::write(state_file(&dir), r#"["X","Y"]"#).unwrap();
        let (done, pending) = load_state(&dir);
        assert!(done.contains("X") && done.contains("Y"));
        assert!(pending.is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    // 先占锁成功、第二次被拒、mark_done 后去重跳过。
    #[test]
    fn try_acquire_exclusive_then_done() {
        let dir = fresh_test_dir("lock");
        let coordinator = DownloadCoordinator::new(&dir);
        let (first, resume) = coordinator.try_acquire(&sample_task("UID_EXCL"));
        assert!(first);
        assert!(!resume);
        let (second, _) = coordinator.try_acquire(&sample_task("UID_EXCL"));
        assert!(!second, "锁有效期内应拒绝二次获取");
        coordinator.mark_done("UID_EXCL");
        let (third, _) = coordinator.try_acquire(&sample_task("UID_EXCL"));
        assert!(!third, "done 应被跳过");
        fs::remove_dir_all(dir).unwrap();
    }

    // 崩溃残留（pending 但锁 pid 已失效）→ recoverable_tasks 能列出，重入标记续传。
    #[test]
    fn recoverable_tasks_and_resume() {
        let dir = fresh_test_dir("recover");
        let coordinator = DownloadCoordinator::new(&dir);
        let (acquired, _) = coordinator.try_acquire(&sample_task("UID_REC"));
        assert!(acquired);
        // 模拟崩溃：删除锁目录（pid 不再存活）。
        let _ = fs::remove_dir_all(coordinator.lock_path("UID_REC"));
        let recoverable = coordinator.recoverable_tasks();
        assert_eq!(recoverable.len(), 1);
        assert_eq!(recoverable[0].file_unique_id, "UID_REC");
        let (again, resume) = coordinator.try_acquire(&sample_task("UID_REC"));
        assert!(again);
        assert!(resume, "崩溃残留应标记续传");
        coordinator.mark_done("UID_REC");
        fs::remove_dir_all(dir).unwrap();
    }

    // .part 扫描：递归找到半成品文件，跳过 .trash。
    #[test]
    fn scan_part_files_recursive() {
        let dir = fresh_test_dir("part");
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::create_dir_all(dir.join(".trash")).unwrap();
        fs::write(dir.join("sub/a.zip.part"), b"x").unwrap();
        fs::write(dir.join(".trash/old.part"), b"x").unwrap();
        fs::write(dir.join("done.zip"), b"x").unwrap();
        let parts = scan_part_files(&dir);
        assert_eq!(parts.len(), 1);
        assert!(parts[0].ends_with("a.zip.part"));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn safe_lock_name_sanitizes() {
        assert_eq!(safe_lock_name("ab/cd?ef"), "ab_cd_ef");
    }
}
