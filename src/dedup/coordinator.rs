use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex};


use super::{now_unix_secs, CachedLink, PartialLinkState, PendingTask, FAIL_RETRY_DELAY_SECS};
use super::state::{load_state, save_state, FailedTasks};

pub struct DownloadCoordinator {
    done: Mutex<HashSet<String>>,
    pending: Mutex<HashMap<String, PendingTask>>,
    links: Mutex<HashMap<String, CachedLink>>,
    partial_links: Mutex<HashMap<String, PartialLinkState>>,
    // 重试耗尽的任务（uid -> reason）：终态，不进 pending，ticker 不再捞起。
    failed: Mutex<FailedTasks>,
    download_dir: PathBuf,
}

impl DownloadCoordinator {
    pub fn new(download_dir: &PathBuf) -> Self {
        let (done, pending, links, partial_links, failed) = load_state(download_dir);
        Self {
            done: Mutex::new(done),
            pending: Mutex::new(pending),
            links: Mutex::new(links),
            partial_links: Mutex::new(partial_links),
            failed: Mutex::new(failed),
            download_dir: download_dir.clone(),
        }
    }

    // 判断某 id 是否已完成（供删消息决策使用）。
    // 查询是否重试耗尽转了 failed 终态（供测试与未来的状态查询用）。
    pub fn is_failed(&self, uid: &str) -> bool {
        self.failed.lock()
            .ok()
            .map(|failed| failed.contains_key(uid))
            .unwrap_or(false)
    }

    pub fn is_done(&self, uid: &str) -> bool {
        self.done.lock()
            .ok()
            .map(|done| done.contains(uid))
            .unwrap_or(false)
    }

    // 取未过期的缓存直链：命中（存在且 expire_at > 当前 Unix 秒）才返回 Some。
    // 需求：过期缓存等于没有，调用方应重新解析；判断基于 SystemTime Unix 秒，跨时区一致。
    // 思路：过期项在读取时顺手从内存清除（惰性清理），不立即触发落盘（下次 flush 时统一写回）。
    pub fn get_cached_link(&self, unique_id: &str) -> Option<CachedLink> {
        let mut links = self.links.lock().ok()?;
        let now = now_unix_secs();
        match links.get(unique_id) {
            Some(link) if link.expire_at > now => Some(link.clone()),
            Some(_) => {
                links.remove(unique_id);
                None
            }
            None => None,
        }
    }

    // 保存解析成功的直链到缓存并落盘，供后续同一文件复用。
    // 需求：解析次数有限，新直链必须持久化，进程重启后仍可复用；与 done/pending 状态共存兼容。
    // 思路：写入内存后调用 flush 原子写回 .seen.json；过期项不会写入（save_state 会过滤）。
    pub fn save_link(&self, unique_id: &str, url: String, expire_at: i64, size: Option<u64>) {
        {
            let mut links = self.links.lock().unwrap_or_else(|e| e.into_inner());
            links.insert(
                unique_id.to_string(),
                CachedLink { url, expire_at, size },
            );
            let mut partial_links = self.partial_links.lock().unwrap_or_else(|e| e.into_inner());
            partial_links.remove(unique_id);
        }
        self.flush();
    }

    // 传输中断时保存直链快照：下次同一文件可以直接复用这条直链从 .part 续传。
    // 需求：断点往往出现在直链解析完成之后；只等下载成功再存会让重启/重转丢掉可用直链。
    // 思路：写独立的 partial_links 表，成功缓存存在时不覆盖；flush 时再按优先级落盘。
    pub fn save_partial_link(
        &self,
        unique_id: &str,
        url: String,
        expire_at: i64,
        partial_bytes: u64,
        size: Option<u64>,
    ) {
        {
            let links = self.links.lock().unwrap_or_else(|e| e.into_inner());
            if links.contains_key(unique_id) {
                return;
            }
            let mut partial_links = self.partial_links.lock().unwrap_or_else(|e| e.into_inner());
            partial_links.insert(
                unique_id.to_string(),
                PartialLinkState {
                    kind: PartialLinkState::marker().to_string(),
                    url,
                    expire_at,
                    partial_bytes,
                    size,
                },
            );
        }
        self.flush();
    }

    // 取中断直链快照：过期项惰性清除，避免重启后拿失效 URL 去续传。
    pub fn get_partial_link(&self, unique_id: &str) -> Option<PartialLinkState> {
        let mut partial_links = self.partial_links.lock().ok()?;
        match partial_links.get(unique_id) {
            Some(state) if state.expire_at > now_unix_secs() => Some(state.clone()),
            Some(_) => {
                partial_links.remove(unique_id);
                None
            }
            None => None,
        }
    }

    // 列出 pending 任务的目标保存路径（不含 .part）：供 .part 兜底扫描区分
    // "有状态记录的续传任务" 与 "真的孤立半成品"。
    // 只读快照：正在下载/待重试的任务（供 HTTP API 展示进度，不改变内部状态）。
    pub fn pending_tasks(&self) -> Vec<crate::dedup::PendingTask> {
        self.pending
            .lock()
            .ok()
            .map(|guard| guard.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn pending_save_paths(&self) -> Vec<String> {
        self.pending_save_path_entries()
            .into_iter()
            .map(|(_uid, path)| path)
            .collect()
    }

    // 带 uid 的 pending 目标路径：调用方可排除自己 uid 的记录（重试/恢复不给自己加后缀）。
    pub fn pending_save_path_entries(&self) -> Vec<(String, String)> {
        let pending = self.pending.lock().ok().map(|p| p.clone()).unwrap_or_default();
        pending
            .values()
            .map(|task| (task.file_unique_id.clone(), task.save_path.clone()))
            .collect()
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

    // 下载失败：保留 pending（供重启后自动重试），只释放锁。
    // 需求：Bot API 无历史消息接口，失败消息无法靠"下次转发"找回；
    //       状态表是唯一任务清单，失败后必须留着，重启 recoverable_tasks 才能扫到并续传。
    // .part 与直链缓存同时保留，续传从断点接。
    pub fn mark_failed(&self, uid: &str) {
        self.mark_failed_with_delay(uid, FAIL_RETRY_DELAY_SECS);
    }

    // 可指定退避秒数：生产走上面的默认常量，测试用短退避验证恢复链路。
    pub fn mark_failed_with_delay(&self, uid: &str, delay_secs: i64) {
        self.set_retry_at(uid, delay_secs);
        self.release_lock(uid);
    }

    // 重试耗尽：转终态 failed——从 pending 移除、记入 failed（落盘为 {"state":"failed"}），
    // 释放锁。load_state 不会把 failed 放回 pending，ticker/recover 都不再捞起，
    // 从而避免一个失败任务无限重试（实测：mehrnet getFile 持续超时导致任务每 30s 重投一次）。
    pub fn mark_failed_exhausted(&self, uid: &str, reason: &str) {
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.remove(uid);
        }
        {
            let mut failed = self.failed.lock().unwrap_or_else(|e| e.into_inner());
            failed.insert(uid.to_string(), reason.to_string());
        }
        self.flush();
        self.release_lock(uid);
    }

    // 只更新 retry_at 并落盘，不释放锁：spawn 内原地重试时用，
    // 保证后台 ticker 看不到"锁已失效"，不会重复投递同一任务。
    pub fn set_retry_at(&self, uid: &str, delay_secs: i64) {
        self.set_retry_at_with_attempts(uid, delay_secs, None);
    }

    // 同时更新累计失败次数（跨 spawn 持久化）：原地重试每次失败都调它，
    // 崩溃后重启仍能从 task:items 读回 attempts，不会把计数重置为 0 而无限重试。
    pub fn set_retry_at_with_attempts(&self, uid: &str, delay_secs: i64, attempts: Option<u32>) {
        {
            let mut pending = self.pending.lock().unwrap_or_else(|err| err.into_inner());
            if let Some(task) = pending.get_mut(uid) {
                task.retry_at = now_unix_secs() + delay_secs;
                if let Some(count) = attempts {
                    task.attempts = count;
                }
            }
        }
        self.flush();
    }

    // 到期可重试的任务（pending 里锁已失效且 retry_at <= now）。
    // 需求：失败任务不能等 Telegram 新消息触发才恢复；后台 tick 周期扫描这里重新投递。
    // 优化（按成本从低到高）：先在锁内用纯内存的时间判断筛出到期项并只 clone 这些，
    // 再 drop 锁，最后才对到期项做 lock_alive 的磁盘 IO（读 pid 文件 + stat /proc）。
    // 否则会对大量未到期任务白做 syscall（原实现先 clone 整表再逐个 lock_alive）。
    pub fn due_retry_tasks(&self, now: i64) -> Vec<PendingTask> {
        let guard = match self.pending.lock() {
            Ok(guard) => guard,
            Err(err) => err.into_inner(),
        };
        let due: Vec<PendingTask> = guard
            .values()
            .filter(|task| task.retry_at == 0 || task.retry_at <= now)
            .cloned()
            .collect();
        drop(guard); // 尽早释放 pending 锁，避免持锁做磁盘 IO 阻塞新任务入队。
        due.into_iter()
            .filter(|task| !self.lock_alive(&task.file_unique_id))
            .collect()
    }

    // 落盘当前状态。
    fn flush(&self) {
        let done = self.done.lock().ok().map(|g| g.clone()).unwrap_or_default();
        let pending = self.pending.lock().ok().map(|g| g.clone()).unwrap_or_default();
        let links = self.links.lock().ok().map(|g| g.clone()).unwrap_or_default();
        let partial_links = self.partial_links.lock().unwrap_or_else(|e| e.into_inner());
        let failed = self.failed.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(err) = save_state(&self.download_dir, &done, &pending, &links, &partial_links, &failed) {
            eprintln!("保存下载状态失败: {}", err);
        }
    }

    pub(crate) fn lock_path(&self, uid: &str) -> PathBuf {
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
pub(super) fn safe_lock_name(uid: &str) -> String {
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
    use crate::dedup::PendingTask;

    fn temp_coordinator(tag: &str) -> (DownloadCoordinator, PathBuf) {
        let dir = std::env::temp_dir().join(format!("tg-dedup-lock-{}-{}", tag, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        (DownloadCoordinator::new(&dir), dir)
    }

    fn task(uid: &str) -> PendingTask {
        PendingTask {
            attempts: 0,
            file_id: "F".to_string(),
            file_unique_id: uid.to_string(),
            chat_id: -100,
            message_id: 1,
            name: "a.zip".to_string(),
            save_path: "/tmp/a.zip".to_string(),
            chat_username: None,
            size: None,
            retry_at: 0,
        }
    }

    #[test]
    fn due_retry_tasks_only_returns_due_and_unlocked() {
        let (coordinator, dir) = temp_coordinator("due_retry");
        let now = now_unix_secs();

        // 未到期：retry_at 在未来，即使锁失效也不该返回。
        let future = task("UID_FUTURE");
        coordinator.try_acquire(&future);
        coordinator.mark_failed("UID_FUTURE"); // 释放锁
        coordinator.set_retry_at("UID_FUTURE", 3600); // 明确设到未来

        // 到期且锁失效：应返回。先 mark_failed 释放锁，再把 retry_at 改到过去
        // （mark_failed 内部会设未来退避，故顺序不能反）。
        let due = task("UID_DUE");
        coordinator.try_acquire(&due);
        coordinator.mark_failed("UID_DUE");
        coordinator.set_retry_at("UID_DUE", -10);

        // 到期但锁还在（原地重试中）：不该返回。
        let locked = task("UID_LOCKED");
        coordinator.try_acquire(&locked);
        coordinator.set_retry_at("UID_LOCKED", -10); // 已过期

        let result = coordinator.due_retry_tasks(now);
        let ids: Vec<&str> = result.iter().map(|task| task.file_unique_id.as_str()).collect();
        assert_eq!(ids, vec!["UID_DUE"], "只返回到期且锁失效的任务");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn set_retry_at_keeps_lock_but_mark_failed_releases() {
        let (coordinator, dir) = temp_coordinator("retry");
        let task = task("UID_RETRY");
        let (acquired, _) = coordinator.try_acquire(&task);
        assert!(acquired);
        assert!(coordinator.lock_alive("UID_RETRY"));

        // 原地重试：只更新 retry_at，不释放锁（ticker 不会重复投递）。
        coordinator.set_retry_at("UID_RETRY", 10);
        assert!(coordinator.lock_alive("UID_RETRY"), "原地重试期间锁必须保持");
        let retry_at = coordinator
            .pending
            .lock()
            .unwrap()
            .get("UID_RETRY")
            .unwrap()
            .retry_at;
        assert!(retry_at > now_unix_secs(), "retry_at 应设到未来");

        // 重试耗尽：mark_failed 释放锁，交 ticker。
        coordinator.mark_failed("UID_RETRY");
        assert!(!coordinator.lock_alive("UID_RETRY"), "mark_failed 必须释放锁");
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[cfg(test)]
mod failed_terminal_tests {
    use super::*;

    #[test]
    fn mark_failed_exhausted_removes_from_pending_and_never_returns() {
        let dir = std::env::temp_dir().join(format!(
            "ldtf-failed-term-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        let coordinator = DownloadCoordinator::new(&dir);
        let task = PendingTask {
            file_id: "F".into(),
            file_unique_id: "UID_FAIL".into(),
            message_id: 1,
            chat_id: -100,
            chat_username: None,
            size: None,
            retry_at: 0,
            attempts: 9,
            name: "x.zip".into(),
            save_path: dir.join("x.zip").to_string_lossy().to_string(),
        };
        assert!(coordinator.try_acquire(&task).0);
        coordinator.set_retry_at_with_attempts("UID_FAIL", 0, Some(10));
        coordinator.mark_failed_exhausted("UID_FAIL", "getFile timeout");

        assert!(coordinator.is_failed("UID_FAIL"), "应记为 failed 终态");
        assert!(!coordinator.is_done("UID_FAIL"), "failed 不是成功");
        assert!(coordinator.pending.lock().unwrap().get("UID_FAIL").is_none(), "应从 pending 移除");
        assert!(coordinator.due_retry_tasks(i64::MAX).iter().all(|t| t.file_unique_id != "UID_FAIL"),
                "ticker 不应再捞起 failed 任务");
        // 重启后 load_state 也不应把它放回 pending。
        let reloaded = DownloadCoordinator::new(&dir);
        assert!(reloaded.is_failed("UID_FAIL"), "failed 应从磁盘恢复");
        assert!(reloaded.pending.lock().unwrap().get("UID_FAIL").is_none(), "重启后仍在 failed 终态");
        let _ = std::fs::remove_dir_all(dir);
    }
}
