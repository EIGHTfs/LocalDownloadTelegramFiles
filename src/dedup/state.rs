use anyhow::{Context, Result as AnyResult};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;


use super::{now_unix_secs, state_file, CACHE_STATUS, CachedLink, PartialLinkState, PendingTask, TaskState};

pub(super) type FailedTasks = HashMap<String, String>; // uid -> reason

pub(super) fn load_state(
    download_dir: &Path,
) -> (
    HashSet<String>,
    HashMap<String, PendingTask>,
    HashMap<String, CachedLink>,
    HashMap<String, PartialLinkState>,
    FailedTasks,
) {
    let path = state_file(download_dir);
    // C3/C4：读新前缀 key（task:items）。
    let value: Value = match crate::storage::load_section(&path, crate::storage::KEY_TASKS) {
        Some(value) => value,
        None => return (HashSet::new(), HashMap::new(), HashMap::new(), HashMap::new(), HashMap::new()),
    };
    let mut done = HashSet::new();
    let mut failed: FailedTasks = HashMap::new();
    let mut pending = HashMap::new();
    let mut links = HashMap::new();
    let mut partial_links = HashMap::new();
    match value {
        Value::Object(map) => {
            for (key, val) in map {
                // tag 统一从 "state"（新）或 "status"（旧）取：done / downloading / direct_link。
                let tag = val.get("state").and_then(Value::as_str)
                    .or_else(|| val.get("status").and_then(Value::as_str));
                match val {
                    Value::String(ref text) if text == "done" => { done.insert(key); }
                    Value::Object(_) if tag == Some("done") => { done.insert(key); }
                    Value::Object(_) if tag == Some(CACHE_STATUS) => {
                        // 直链缓存项：过期项直接忽略，有效项加载进内存并按 uid 索引。
                        let (successful_link, partial_link) = parse_cached_link(&val);
                        if let Some(link) = successful_link {
                            if link.expire_at > now_unix_secs() {
                                links.insert(key.clone(), link);
                            }
                        }
                        if let Some((link_key, state)) = partial_link {
                            if state.expire_at > now_unix_secs() {
                                partial_links.insert(link_key, state);
                            }
                        }
                    }
                    Value::Object(_) if tag == Some("downloading") => {
                        if let Some(task) = parse_pending(&val) {
                            pending.insert(key, task);
                        }
                    }
                    // Retry-exhausted terminal state: record as failed, never re-queued by ticker.
                    Value::Object(_) if tag == Some("failed") => {
                        let reason = val.get("reason").and_then(Value::as_str).unwrap_or("").to_string();
                        failed.insert(key.clone(), reason);
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    (done, pending, links, partial_links, failed)
}

// C3：从 JSON 对象解析 PendingTask（显式状态或旧 downloading 格式均支持）。
// 字段不全返回 None（不编造默认值）。
fn parse_pending(value: &Value) -> Option<PendingTask> {
    // 显式状态：state 字段是 "downloading"/"retry_wait"/"parsing"/"queued"/"committing"。
    // 用 TaskState 反序列化校验状态合法性，旧格式仍走 status=="downloading" 分支。
    let status = if let Some(state_tag) = value.get("state").and_then(Value::as_str) {
        let parsed: TaskState = serde_json::from_value(json!({"state": state_tag})).ok()?;
        match parsed {
            TaskState::Downloading | TaskState::RetryWait { .. } | TaskState::Parsing
            | TaskState::Queued | TaskState::Committing => "downloading",
            _ => return None,
        }
    } else {
        value.get("status")?.as_str()?
    };
    if status != "downloading" { return None; }
    Some(PendingTask {
        file_id: value.get("file_id")?.as_str()?.to_string(),
        file_unique_id: value.get("file_unique_id")?.as_str()?.to_string(),
        message_id: value.get("message_id")?.as_i64()?,
        chat_id: value.get("chat_id")?.as_i64()?,
        chat_username: value.get("chat_username").and_then(Value::as_str).map(str::to_string),
        size: value.get("size").and_then(Value::as_u64).filter(|n| *n > 0),
        retry_at: value.get("retry_at").and_then(Value::as_i64).unwrap_or(0),
        attempts: value.get("attempts").and_then(Value::as_u64).unwrap_or(0) as u32,
        name: value.get("name")?.as_str()?.to_string(),
        save_path: value.get("save_path")?.as_str()?.to_string(),
    })
}

// 从 JSON 对象解析直链状态：成功缓存与中断快照共用 status，靠 kind 区分。
// 需求：失败时留下的直链不能被当成成功缓存复用。
// 思路：返回两个可选值，由调用方分别放进 links / partial_links；字段损坏只跳过这一条。
// size 读取：0 视为无效（当 None）——否则校验会用 expected=0 判所有非空文件"大小不符"并删掉下好的文件。
fn read_link_size(value: &Value) -> Option<u64> {
    value.get("size").and_then(Value::as_u64).filter(|size| *size > 0)
}

fn parse_cached_link(
    value: &Value,
) -> (Option<CachedLink>, Option<(String, PartialLinkState)>) {
    // C3/C4：tag 从 "state"（新）或 "status"（旧）取，兼容过渡期两种格式。
    let tag = value.get("state").and_then(Value::as_str)
        .or_else(|| value.get("status").and_then(Value::as_str));
    if tag != Some(CACHE_STATUS) {
        return (None, None);
    }
    let Some(url) = value.get("url").and_then(Value::as_str) else {
        return (None, None);
    };
    let Some(expire_at) = value.get("expire_at").and_then(Value::as_i64) else {
        return (None, None);
    };
    if value.get("kind").and_then(Value::as_str) == Some(PartialLinkState::marker()) {
        let partial_bytes = value
            .get("partial_bytes")
            .and_then(Value::as_u64)
            .unwrap_or_default();
        let key = value
            .get("key")
            .and_then(Value::as_str)
            .unwrap_or(url)
            .to_string();
        return (
            None,
            Some((
                key,
                PartialLinkState {
                    kind: PartialLinkState::marker().to_string(),
                    url: url.to_string(),
                    expire_at,
                    partial_bytes,
                    size: read_link_size(value),
                },
            )),
        );
    }
    (
        Some(CachedLink {
            url: url.to_string(),
            expire_at,
            size: read_link_size(value),
        }),
        None,
    )
}

// 写状态：done 为字符串，pending 为对象；临时文件 + rename 原子落盘。
pub(super) fn save_state(
    download_dir: &Path,
    done: &HashSet<String>,
    pending: &HashMap<String, PendingTask>,
    links: &HashMap<String, CachedLink>,
    partial_links: &HashMap<String, PartialLinkState>,
    failed: &FailedTasks,
) -> AnyResult<()> {
    let path = state_file(download_dir);
    let mut object = serde_json::Map::new();
    for id in done {
        object.insert(id.clone(), json!({"state": "done"}));
    }
    // 重试耗尽的任务写终态 failed：load_state 不会把它放回 pending，ticker 不再捞起。
    for (uid, reason) in failed {
        object.insert(uid.clone(), json!({"state": "failed", "reason": reason}));
    }
    for (uid, task) in pending {
        object.insert(uid.clone(), json!({
            "state": "downloading",
            "file_id": task.file_id,
            "file_unique_id": task.file_unique_id,
            "message_id": task.message_id,
            "chat_id": task.chat_id,
            "chat_username": task.chat_username,
            "size": task.size,
            "retry_at": task.retry_at,
            "attempts": task.attempts,
            "name": task.name,
            "save_path": task.save_path,
        }));
    }
    // 直链缓存与 done/pending 共存；只写未过期项，过期项在落盘时顺手清理。
    let now = now_unix_secs();
    for (uid, link) in links {
        if link.expire_at <= now { continue; }
        object.insert(uid.clone(), json!({
            "state": CACHE_STATUS,
            "url": link.url,
            "expire_at": link.expire_at,
            "size": link.size,
        }));
    }
    // 中断快照与成功缓存同格兼容：写 kind=partial 与 .part 大小，过期项落盘时清理。
    // 思路：同一 key 下成功缓存优先；只有没有成功缓存时才写快照，避免失败链接顶掉好链接。
    for (key, partial) in partial_links {
        if partial.expire_at <= now || links.contains_key(key) {
            continue;
        }
        object.insert(key.clone(), json!({
            "state": CACHE_STATUS,
            "kind": partial.kind,
            "key": key,
            "url": partial.url,
            "expire_at": partial.expire_at,
            "partial_bytes": partial.partial_bytes,
            "size": partial.size,
        }));
    }
    crate::storage::save_section(&path, crate::storage::KEY_TASKS, &Value::Object(object))
        .with_context(|| format!("提交状态文件失败: {:?}", path))?;
    Ok(())
}

// 下载协调器：进程内 Mutex 保护状态，跨进程用锁目录互斥。

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dedup::coordinator::{safe_lock_name, scan_part_files, DownloadCoordinator};
    use std::fs;
    use std::path::PathBuf;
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
            attempts: 0,
            file_id: "FID1".to_string(),
            file_unique_id: uid.to_string(),
            message_id: 36,
            chat_id: -1001234567890,
            chat_username: None,
            size: None,
            retry_at: 0,
            name: "a.zip".to_string(),
            save_path: "downloads/a.zip".to_string(),
        }
    }

    // 新格式：done 字符串 + downloading 对象都能正确加载。
    #[test]
    fn load_state_reads_done_and_pending() {
        let dir = fresh_test_dir("state");
        fs::write(state_file(&dir), r#"{"task:items":{"UID_DONE":{"state":"done"},"UID_PEND":{"state":"downloading","file_id":"F","file_unique_id":"UID_PEND","message_id":9,"chat_id":-100,"name":"n.zip","save_path":"p"}}}"#).unwrap();
        let (done, pending, links, _partial_links, _failed) = load_state(&dir);
        assert!(done.contains("UID_DONE"));
        let task = pending.get("UID_PEND").expect("pending 应加载");
        assert_eq!(task.message_id, 9);
        assert_eq!(task.name, "n.zip");
        assert!(links.is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    // 直链缓存：有效期内的项能读回；过期项加载时被忽略。
    #[test]
    fn load_state_reads_cached_link_and_skips_expired() {
        let dir = fresh_test_dir("cache_load");
        let future = now_unix_secs() + 3600;
        let past = now_unix_secs() - 10;
        fs::write(
            state_file(&dir),
            format!(
                r#"{{"task:items":{{"UID_LIVE":{{"state":"direct_link","url":"http://live","expire_at":{}}},"UID_OLD":{{"state":"direct_link","url":"http://old","expire_at":{}}}}}}}"#,
                future, past
            ),
        )
        .unwrap();
        let (done, pending, links, _partial_links, _failed) = load_state(&dir);
        assert!(done.is_empty() && pending.is_empty());
        assert_eq!(links.get("UID_LIVE").expect("未过期缓存应加载").url, "http://live");
        assert!(!links.contains_key("UID_OLD"), "过期缓存加载时应忽略");
        fs::remove_dir_all(dir).unwrap();
    }

    // C4：save_state 必须写新前缀 key（task:items）且用显式 state tag，
    // 不能靠双读旧格式蒙混（否则迁移后仍是旧格式）。
    #[test]
    fn save_state_uses_new_key_and_explicit_state_tag() {
        let dir = fresh_test_dir("newfmt");
        let done: HashSet<String> = ["UID_DONE".to_string()].into_iter().collect();
        let pending: HashMap<String, PendingTask> = HashMap::new();
        let links: HashMap<String, CachedLink> = HashMap::new();
        let partials: HashMap<String, PartialLinkState> = HashMap::new();
        super::save_state(&dir, &done, &pending, &links, &partials, &Default::default()).unwrap();
        let raw: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(state_file(&dir)).unwrap()).unwrap();
        assert!(raw.get("task:items").is_some(), "应写 task:items 新 key");
        assert_eq!(raw["task:items"]["UID_DONE"]["state"], "done", "done 应是显式 state 对象");
    }

    // save_link 落盘后能被新 coordinator 读回；过期项不会被持久化。
    #[test]
    fn save_link_persists_and_get_cached_link_checks_expiry() {
        let dir = fresh_test_dir("cache_save");
        let coordinator = DownloadCoordinator::new(&dir);
        let future = now_unix_secs() + 3600;
        coordinator.save_link("UID_CACHE", "http://direct/file".to_string(), future, Some(123456));
        let hit = coordinator.get_cached_link("UID_CACHE").expect("未过期缓存应命中");
        assert_eq!(hit.url, "http://direct/file");
        assert_eq!(hit.expire_at, future);
        assert_eq!(hit.size, Some(123456), "size 应在缓存命中时可读回");
        // 新实例从 .seen.json 重建，仍可读回同一条缓存（持久化验证）。
        let reloaded = DownloadCoordinator::new(&dir);
        assert_eq!(
            reloaded.get_cached_link("UID_CACHE").expect("重启后缓存应仍有效").url,
            "http://direct/file"
        );
        assert_eq!(
            reloaded.get_cached_link("UID_CACHE").expect("重启后缓存应仍有效").size,
            Some(123456),
            "size 应随 .seen.json 持久化"
        );
        // 过期项：保存后 get 返回 None（惰性清理），且不会写进状态表。
        coordinator.save_link("UID_EXPIRED", "http://old".to_string(), now_unix_secs() - 1, None);
        assert!(coordinator.get_cached_link("UID_EXPIRED").is_none());
        let text = fs::read_to_string(state_file(&dir)).unwrap();
        assert!(!text.contains("UID_EXPIRED"), "过期缓存不应持久化");
        fs::remove_dir_all(dir).unwrap();
    }

    // 中断直链快照：失败后落盘、重启可读，且成功缓存不会被失败快照顶掉。
    #[test]
    fn save_partial_link_persists_without_overwriting_success() {
        let dir = fresh_test_dir("partial_link");
        let coordinator = DownloadCoordinator::new(&dir);
        let future = now_unix_secs() + 3600;
        coordinator.save_link("UID_OK", "http://success/file".to_string(), future, Some(500));
        coordinator.save_partial_link(
            "UID_FAIL",
            "http://interrupted/file".to_string(),
            future,
            165_000_000,
            Some(200_000_000),
        );
        // 成功 key 已存在时，失败快照不得覆盖成功缓存。
        coordinator.save_partial_link(
            "UID_OK",
            "http://stale/file".to_string(),
            future,
            1024,
            Some(2048),
        );
        assert_eq!(
            coordinator.get_cached_link("UID_OK").expect("成功缓存应保留").url,
            "http://success/file"
        );
        let partial = coordinator
            .get_partial_link("UID_FAIL")
            .expect("中断直链应可读");
        assert_eq!(partial.url, "http://interrupted/file");
        assert_eq!(partial.partial_bytes, 165_000_000);
        assert_eq!(partial.size, Some(200_000_000), "partial 快照应带 size");

        let reloaded = DownloadCoordinator::new(&dir);
        assert_eq!(
            reloaded.get_cached_link("UID_OK").expect("重启后成功缓存仍在").url,
            "http://success/file"
        );
        assert_eq!(
            reloaded.get_partial_link("UID_FAIL").expect("重启后中断直链仍在").url,
            "http://interrupted/file"
        );
        assert!(reloaded.get_partial_link("UID_OK").is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    // 缓存项无 size 字段或 size=0：成功缓存与 partial 快照都读成 None，下载层跳过大小校验。
    #[test]
    fn cache_without_size_loads_as_none() {
        let dir = fresh_test_dir("legacy_no_size");
        let future = now_unix_secs() + 3600;
        fs::write(
            state_file(&dir),
            serde_json::json!({
              "task:items": {
                "UID_OLD": {
                    "status": CACHE_STATUS,
                    "url": "http://old/file",
                    "expire_at": future
                },
                "UID_OLD_PARTIAL": {
                    "status": CACHE_STATUS,
                    "kind": PartialLinkState::marker(),
                    "key": "UID_OLD_PARTIAL",
                    "url": "http://old/partial",
                    "expire_at": future,
                    "partial_bytes": 512
                },
                "UID_ZERO_SIZE": {
                    "status": CACHE_STATUS,
                    "url": "http://zero/size",
                    "expire_at": future,
                    "size": 0
                },
                "UID_ZERO_PARTIAL": {
                    "status": CACHE_STATUS,
                    "kind": PartialLinkState::marker(),
                    "key": "UID_ZERO_PARTIAL",
                    "url": "http://zero/partial",
                    "expire_at": future,
                    "partial_bytes": 128,
                    "size": 0
                }
              }
            })
            .to_string(),
        )
        .unwrap();
        let coordinator = DownloadCoordinator::new(&dir);
        assert_eq!(coordinator.get_cached_link("UID_OLD").expect("无 size 的缓存应可读").size, None);
        assert_eq!(coordinator.get_partial_link("UID_OLD_PARTIAL").expect("无 size 的快照应可读").size, None);
        // size=0 视为无效：不能让校验用 expected=0 把非空文件判"大小不符"并删掉下好的文件。
        assert_eq!(coordinator.get_cached_link("UID_ZERO_SIZE").expect("应可读").size, None);
        assert_eq!(coordinator.get_partial_link("UID_ZERO_PARTIAL").expect("应可读").size, None);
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

