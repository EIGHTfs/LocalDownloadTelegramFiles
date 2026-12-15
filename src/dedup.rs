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
    // 群 id：恢复任务据此删消息/发状态回复；None=旧记录无此字段（恢复时不删不回，兼容）。
    pub chat_id: Option<i64>,
    // 消息里的文件大小（Bot API 视角）：用于大小分流——小文件直接走 Bot API，
    // 大文件跳过 Bot API 直接走解析站；None=未知（按老流程两通道都试）。
    pub size: Option<u64>,
    // 下次允许重试的 unix 秒；0=立即可试。失败后由 mark_failed 设为 now+退避，
    // 后台 tick 到期才重新投递（避免失败任务无间隔重试）。
    pub retry_at: i64,
    pub name: String,
    pub save_path: String,
}

// 失败任务的下次重试退避（秒）：避免失败后无间隔反复撞站点。
const FAIL_RETRY_DELAY_SECS: i64 = 60;

// 状态文件路径：下载目录下的 .seen.json（历史名字，兼容旧版本）。
fn state_file(download_dir: &Path) -> PathBuf {
    download_dir.join(".seen.json")
}

// 已解析直链的缓存项：url 为可直接交给 curl 的下载链接，expire_at 为 Unix 秒过期时刻。
// 需求：解析站每日解析次数有限，已解析过的直链在有效期内应直接复用，
//       避免重复解析耗光额度。缓存随状态表 .seen.json 一起持久化，进程重启后依然可用。
// 思路：expire_at 用 Unix 秒（SystemTime），与具体时区无关；读取时用当前时间判断是否过期。
#[derive(Clone, Debug)]
pub struct CachedLink {
    pub url: String,
    pub expire_at: i64,
    // 解析站给出的文件预期字节数：命中缓存时传给下载层做提交前大小校验。
    // 需求：缓存命中是重复下载的大头，没有 size 就等于绕开大小校验。
    // 兼容：旧 .seen.json 没有该字段时读成 None，下载层据此跳过校验。
    pub size: Option<u64>,
}

// 传输中断时留下的直链快照：与成功缓存分开保存，避免失败链接顶掉可用的成功链接。
// 思路：额外记 .part 当时的字节数，供下次续传时核对/记日志；状态字段与成功缓存同格兼容，
//       读取时按 kind 区分，旧记录没有 kind 仍按成功缓存处理。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartialLinkState {
    pub kind: String,
    pub url: String,
    pub expire_at: i64,
    pub partial_bytes: u64,
    // 同 CachedLink：中断快照恢复缓存路径时也要带 size 校验。
    pub size: Option<u64>,
}

impl PartialLinkState {
    pub fn marker() -> &'static str { "partial" }
}

// 当前 Unix 秒。缓存过期判断统一走这里，便于测试时对照（生产用真实时间）。
fn now_unix_secs() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// JSON 状态表中缓存项的键名：一个 uid 对应一条 {url, expire_at} 记录。
// 需求：与 done 字符串、downloading 对象共存于同一个 .seen.json 对象，互不干扰。
// 思路：用独立键前缀表达"这是一条缓存记录"，load_state / save_state 按 status 字段区分类型。
const CACHE_STATUS: &str = "direct_link";

// 读状态：返回 (done 集合, downloading 任务表)。
// 需求：兼容三种历史格式——纯数组(全 done)、{uid:"done"}、{uid:"downloading"} 对象。
// 思路：逐项判断值的类型：字符串按 tag 处理，对象按 PendingTask 解析。
pub fn load_state(
    download_dir: &Path,
) -> (
    HashSet<String>,
    HashMap<String, PendingTask>,
    HashMap<String, CachedLink>,
    HashMap<String, PartialLinkState>,
) {
    let path = state_file(download_dir);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(_) => return (HashSet::new(), HashMap::new(), HashMap::new(), HashMap::new()),
    };
    let value: Value = match serde_json::from_str(&text) {
        Ok(value) => value,
        Err(err) => {
            eprintln!("下载状态文件解析失败（将重建）: {}", err);
            return (HashSet::new(), HashMap::new(), HashMap::new(), HashMap::new());
        }
    };
    let mut done = HashSet::new();
    let mut pending = HashMap::new();
    let mut links = HashMap::new();
    let mut partial_links = HashMap::new();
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
                    Value::Object(ref obj) if obj.get("status").and_then(Value::as_str) == Some(CACHE_STATUS) => {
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
    (done, pending, links, partial_links)
}

// 从 JSON 对象解析 PendingTask；字段不全返回 None（不编造默认值）。
fn parse_pending(value: &Value) -> Option<PendingTask> {
    if value.get("status")?.as_str()? != "downloading" { return None; }
    Some(PendingTask {
        file_id: value.get("file_id")?.as_str()?.to_string(),
        file_unique_id: value.get("file_unique_id")?.as_str()?.to_string(),
        message_id: value.get("message_id")?.as_i64()?,
        chat_id: value.get("chat_id").and_then(Value::as_i64),
        size: value.get("size").and_then(Value::as_u64).filter(|n| *n > 0),
        retry_at: value.get("retry_at").and_then(Value::as_i64).unwrap_or(0),
        name: value.get("name")?.as_str()?.to_string(),
        save_path: value.get("save_path")?.as_str()?.to_string(),
    })
}

// 从 JSON 对象解析直链状态：成功缓存与中断快照共用 status，靠 kind 区分。
// 需求：失败时留下的直链不能被当成成功缓存复用，但旧记录没有 kind 时仍要保持可读。
// 思路：返回两个可选值，由调用方分别放进 links / partial_links；字段损坏只跳过这一条。
// size 读取：0 视为无效（当 None）——否则校验会用 expected=0 判所有非空文件"大小不符"并删掉下好的文件。
fn read_link_size(value: &Value) -> Option<u64> {
    value.get("size").and_then(Value::as_u64).filter(|size| *size > 0)
}

fn parse_cached_link(
    value: &Value,
) -> (Option<CachedLink>, Option<(String, PartialLinkState)>) {
    if value.get("status").and_then(Value::as_str) != Some(CACHE_STATUS) {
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
fn save_state(
    download_dir: &Path,
    done: &HashSet<String>,
    pending: &HashMap<String, PendingTask>,
    links: &HashMap<String, CachedLink>,
    partial_links: &HashMap<String, PartialLinkState>,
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
            "chat_id": task.chat_id,
            "size": task.size,
            "retry_at": task.retry_at,
            "name": task.name,
            "save_path": task.save_path,
        }));
    }
    // 直链缓存与 done/pending 共存；只写未过期项，过期项在落盘时顺手清理。
    let now = now_unix_secs();
    for (uid, link) in links {
        if link.expire_at <= now { continue; }
        object.insert(uid.clone(), json!({
            "status": CACHE_STATUS,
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
            "status": CACHE_STATUS,
            "kind": partial.kind,
            "key": key,
            "url": partial.url,
            "expire_at": partial.expire_at,
            "partial_bytes": partial.partial_bytes,
            "size": partial.size,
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
    links: Mutex<HashMap<String, CachedLink>>,
    partial_links: Mutex<HashMap<String, PartialLinkState>>,
    download_dir: PathBuf,
}

impl DownloadCoordinator {
    pub fn new(download_dir: &PathBuf) -> Self {
        let (done, pending, links, partial_links) = load_state(download_dir);
        Self {
            done: Mutex::new(done),
            pending: Mutex::new(pending),
            links: Mutex::new(links),
            partial_links: Mutex::new(partial_links),
            download_dir: download_dir.clone(),
        }
    }

    // 判断某 id 是否已完成（供删消息决策使用）。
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
    pub fn pending_save_paths(&self) -> Vec<String> {
        let pending = self.pending.lock().ok().map(|p| p.clone()).unwrap_or_default();
        pending.values().map(|task| task.save_path.clone()).collect()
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
        // 不删 pending——保留完整任务上下文供恢复；设下次重试时间（退避），
        // 由后台 tick / 启动恢复在到期后重新投递。
        {
            let mut pending = self.pending.lock().unwrap_or_else(|err| err.into_inner());
            if let Some(task) = pending.get_mut(uid) {
                task.retry_at = now_unix_secs() + FAIL_RETRY_DELAY_SECS;
            }
        }
        self.flush();
        self.release_lock(uid);
    }

    // 到期可重试的任务（pending 里锁已失效且 retry_at <= now）。
    // 需求：失败任务不能等 Telegram 新消息触发才恢复；后台 tick 周期扫描这里重新投递。
    pub fn due_retry_tasks(&self, now: i64) -> Vec<PendingTask> {
        let pending = self.pending.lock().ok().map(|g| g.clone()).unwrap_or_default();
        pending
            .into_values()
            .filter(|task| !self.lock_alive(&task.file_unique_id))
            .filter(|task| task.retry_at == 0 || task.retry_at <= now)
            .collect()
    }

    // 落盘当前状态。
    fn flush(&self) {
        let done = self.done.lock().ok().map(|g| g.clone()).unwrap_or_default();
        let pending = self.pending.lock().ok().map(|g| g.clone()).unwrap_or_default();
        let links = self.links.lock().ok().map(|g| g.clone()).unwrap_or_default();
        let partial_links = self.partial_links.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(err) = save_state(&self.download_dir, &done, &pending, &links, &partial_links) {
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
            chat_id: Some(-1001234567890),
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
        fs::write(state_file(&dir), r#"{"UID_DONE":"done","UID_PEND":{"status":"downloading","file_id":"F","file_unique_id":"UID_PEND","message_id":9,"name":"n.zip","save_path":"p"}}"#).unwrap();
        let (done, pending, links, _partial_links) = load_state(&dir);
        assert!(done.contains("UID_DONE"));
        let task = pending.get("UID_PEND").expect("pending 应加载");
        assert_eq!(task.message_id, 9);
        assert_eq!(task.name, "n.zip");
        assert!(links.is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    // 旧格式纯数组兼容为 done。
    #[test]
    fn load_state_reads_legacy_array_as_done() {
        let dir = fresh_test_dir("legacy");
        fs::write(state_file(&dir), r#"["X","Y"]"#).unwrap();
        let (done, pending, links, _partial_links) = load_state(&dir);
        assert!(done.contains("X") && done.contains("Y"));
        assert!(pending.is_empty());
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
                r#"{{"UID_LIVE":{{"status":"direct_link","url":"http://live","expire_at":{}}},"UID_OLD":{{"status":"direct_link","url":"http://old","expire_at":{}}}}}"#,
                future, past
            ),
        )
        .unwrap();
        let (done, pending, links, _partial_links) = load_state(&dir);
        assert!(done.is_empty() && pending.is_empty());
        assert_eq!(links.get("UID_LIVE").expect("未过期缓存应加载").url, "http://live");
        assert!(!links.contains_key("UID_OLD"), "过期缓存加载时应忽略");
        fs::remove_dir_all(dir).unwrap();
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

    // 旧 .seen.json 无 size 字段：成功缓存与 partial 快照都读成 None，兼容历史数据。
    #[test]
    fn legacy_cache_without_size_loads_as_none() {
        let dir = fresh_test_dir("legacy_no_size");
        let future = now_unix_secs() + 3600;
        fs::write(
            state_file(&dir),
            serde_json::json!({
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
            })
            .to_string(),
        )
        .unwrap();
        let coordinator = DownloadCoordinator::new(&dir);
        assert_eq!(coordinator.get_cached_link("UID_OLD").expect("旧缓存应可读").size, None);
        assert_eq!(coordinator.get_partial_link("UID_OLD_PARTIAL").expect("旧快照应可读").size, None);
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
