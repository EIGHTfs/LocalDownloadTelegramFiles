// 下载状态与并发锁层：以 file_unique_id 为键管理下载状态，防止同一文件被并发下载，
// 并在进程重启后能自动恢复未完成的下载（无需用户重新转发）。
// 需求：同一文件重复转发只下载一份；正在下载中(含跨进程)不能再起一个任务；
//       中断的半成品下次能续传而非从头下；崩溃重启后 bot 自己恢复 downloading 的任务。
// 思路：状态存 JSON：done 项为字符串 "done"，downloading 项为含完整上下文的对象；
//       进程内 Mutex 拦同实例并发；跨进程用"原子建锁目录"互斥；
//       半成品用 .part 后缀，成功才 rename 为最终名，状态与文件系统双重印证。

use std::path::{Path, PathBuf};

// 一个未完成下载任务的完整上下文（重启恢复所需）。
// 需求：重启后要重建下载，必须知道 file_id/message_id/文件名/保存路径/唯一键。
// 思路：全部存在状态表里，不依赖内存；file_id 可能过期，但 message_id + 公开群 username
//       可拼 t.me 链接走解析站，所以两者都存。
#[derive(Clone, Debug)]
pub struct PendingTask {
    pub file_id: String,
    pub file_unique_id: String,
    pub message_id: i64,
    // 来源群 id：恢复任务据此删消息/发状态回复。
    pub chat_id: i64,
    // 来源群的公开 username（消息 chat.username 自动获取，拼 t.me 链接用）；随任务持久化。
    pub chat_username: Option<String>,
    // 消息里的文件大小（Bot API 视角）：用于大小分流——小文件直接走 Bot API，
    // 大文件跳过 Bot API 直接走解析站；None=未知（按老流程两通道都试）。
    pub size: Option<u64>,
    // 下次允许重试的 unix 秒；0=立即可试。失败后由 mark_failed 设为 now+退避，
    // 后台 tick 到期才重新投递（避免失败任务无间隔重试）。
    pub retry_at: i64,
    // 跨 spawn 累计失败次数：达到 MAX_RETRY_ATTEMPTS 后转 failed 终态，不再无限重试。
    pub attempts: u32,
    pub name: String,
    pub save_path: String,
}

// 失败任务的下次重试退避（秒）：避免失败后无间隔反复撞站点。
// 需求：失败任务不能被退避拖到所有新任务之后（实测 60s+30s ticker 导致 17 分钟后才重试），
//       缩到 10s，让失败任务在站点冷却窗口过后尽快回到队列。
const FAIL_RETRY_DELAY_SECS: i64 = 10;

// 状态文件路径：下载目录下的 state.json（tasks 分节）。
pub(crate) fn state_file(download_dir: &Path) -> PathBuf {
    crate::storage::state_path_for(download_dir)
}

// 已解析直链的缓存项：url 为可直接交给 curl 的下载链接，expire_at 为 Unix 秒过期时刻。
// 需求：解析站每日解析次数有限，已解析过的直链在有效期内应直接复用，
//       避免重复解析耗光额度。缓存随 state.json 的 tasks 分节持久化，进程重启后依然可用。
// 思路：expire_at 用 Unix 秒（SystemTime），与具体时区无关；读取时用当前时间判断是否过期。
#[derive(Clone, Debug)]
pub struct CachedLink {
    pub url: String,
    pub expire_at: i64,
    // 解析站给出的文件预期字节数：命中缓存时传给下载层做提交前大小校验。
    // 需求：缓存命中是重复下载的大头，没有 size 就等于绕开大小校验。
    // 字段缺失或为 0 时读成 None，下载层据此跳过校验。
    pub size: Option<u64>,
}

// 传输中断时留下的直链快照：与成功缓存分开保存，避免失败链接顶掉可用的成功链接。
// 思路：额外记 .part 当时的字节数，供下次续传时核对/记日志；与成功缓存同格存放，
//       读取时按 kind 区分。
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
pub(crate) fn now_unix_secs() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// JSON 状态表中缓存项的键名：一个 uid 对应一条 {url, expire_at} 记录。
// 需求：与 done 字符串、downloading 对象共存于同一个 .seen.json 对象，互不干扰。
// 思路：用独立键前缀表达"这是一条缓存记录"，load_state / save_state 按 status 字段区分类型。
pub(crate) const CACHE_STATUS: &str = "direct_link";

// 读状态：返回 (done 集合, downloading 任务表, 直链缓存, 中断快照)。
// 思路：对象里 {uid:"done"} 为已完成、{uid:{status:"downloading",...}} 为待办任务、
//       {status:"direct_link"} 为直链缓存；其它值忽略。

mod coordinator;
mod state;
mod task_state;

pub use task_state::TaskState;

pub use coordinator::{scan_part_files, DownloadCoordinator};
