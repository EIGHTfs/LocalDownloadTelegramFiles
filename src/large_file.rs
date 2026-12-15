// 大文件下载适配层：调用方只说"下载这个文件"，不关心底层走哪条通道。
// 需求意图：Bot API 有 20MB 下载上限，超过的文件取不到 file_path；但公开群的消息有 t.me 链接，
//          可交给外部下载器拉原文件。底层通道（Bot API / 公开链接 / 未来的 tgapi）会变，
//          业务层不应跟着改，故收敛到本模块单一入口。
// 设计约束（版本适配层）：
//   1. 通道按"信息量与可靠性"从高到低探测，命中即用，顺序写在 CHANNEL 注释里；
//   2. 命中打一次性日志 [large-file-source] channel=<name>，升级出问题时一眼看出走哪条路；
//   3. 拿不到不抛错、不编造默认值——返回 NeedsManual，由业务层决定降级动作；
//   4. 本层只负责"下载/给出下载线索",删除消息、去重记账等判定留在业务层。

use crate::api;
use crate::config::{ResolverProtocol, ResolverSite};
use crate::dedup::DownloadCoordinator;
use crate::error_policy;
use anyhow::{anyhow, Context, Result as AnyResult};
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// 解析串行锁：全局同时只允许 1 个解析请求，避免一次性转发几十个文件时同时打解析站导致限流。
// 需求：大文件不要一次性全去解析，按顺序；Semaphore(1) 让解析排队。
// 思路：tokio::sync::Semaphore const_new(1) + OnceLock 惰性全局实例，调用处 acquire().await。
static RESOLVE_SEMAPHORE: OnceLock<tokio::sync::Semaphore> = OnceLock::new();

fn resolve_semaphore() -> &'static tokio::sync::Semaphore {
    RESOLVE_SEMAPHORE.get_or_init(|| tokio::sync::Semaphore::const_new(1))
}

// 解析站请求必须带的浏览器头。
// 需求：解析站校验 Referer/Origin/X-Requested-With/UA，缺一返回 403。
const RESOLVER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

// 解析站限制由配置侧维护（配额/冷却/直链有效期各不相同）。
// 根据错误工厂的动作执行降权；NoPenalty（确定性失败）不降权站点。
// 需求：错误分类与处理集中在 error_policy，调用方只执行动作。
fn apply_action(health: &ResolverHealth, base: &str, action: error_policy::Action) {
    match action {
        error_policy::Action::Penalize { duration, .. } => health.penalize(base, duration),
        error_policy::Action::NoPenalty => {}
    }
}
// 直链缓存兜底有效期：站点未给出 expires_in、直链里也没有秒级时间戳时使用。
// 需求：json_same_host 协议站点返回的直链有效期可能较短（例如 2 小时级别），
//       取 2h 既能减少解析又不至于用到过期链接。
const DEFAULT_LINK_TTL_SECS: i64 = 2 * 60 * 60;

// curl 传输中断（18=内容长度不符 / 56=接收失败）最多从断点续传重试几次。
// 需求：裸 --retry 每次都从头下，大文件会反复归零；改成有上限的 -C - 循环，既不无限卡住也不重下。
const CURL_TRANSFER_RETRY_LIMIT: usize = 3;
// 断流后重试间隔：给对端与网络一点恢复时间，避免立刻重连又断在同一位置。
const CURL_RETRY_DELAY_MS: u64 = 1000;
// 单次 curl 的连接/总超时：沿用原实现的量级，避免把 5xx/限流站拖到超时才换站。
const CURL_CONNECT_TIMEOUT_SECS: u64 = 15;
const CURL_MAX_TIME_SECS: u64 = 1800;

// 排队轮询上限：总超时 15 分钟、间隔 6 秒；防止站点一直 blocked 时无限等待。
// 需求：线上 queued 响应可能长时间 blocked（server_busy），必须有上限后换站。
const QUEUE_POLL_TOTAL_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const QUEUE_POLL_INTERVAL: Duration = Duration::from_secs(6);
// 防误判读取文件头的字节数：JSON 排队/错误响应都很短，128 字节足够判定。
const JSON_SNIFF_BYTES: u64 = 128;

// 把下载响应检测为 JSON 的结果分类：普通二进制、排队响应、其它 JSON（错误/异常）。
#[derive(Debug, PartialEq, Eq)]
enum DownloadJsonKind {
    Binary,
    Queued { poll_path: String },
    OtherJson,
}

// 读取文件头判断是否是 JSON 响应；排队响应额外取出 poll 路径。
// 需求：org /api/download 现在 HTTP200 返回 queued JSON，绝不能当文件成功。
// 思路：只看开头非空白字符是否为 { 或 [，再用 serde_json 确认；
//       排队判定用 queued=true 或 code=queued（大小写不敏感），poll 路径兼容 poll/poll_url/url。
fn sniff_download_json(part_path: &Path) -> DownloadJsonKind {
    let mut file = match std::fs::File::open(part_path) {
        Ok(file) => file,
        Err(_) => return DownloadJsonKind::Binary,
    };
    use std::io::Read;
    let mut buffer = vec![0u8; JSON_SNIFF_BYTES as usize];
    let read = file.read(&mut buffer).unwrap_or(0);
    let text = String::from_utf8_lossy(&buffer[..read]);
    let trimmed = text.trim_start();
    if !trimmed.starts_with('{') && !trimmed.starts_with('[') {
        return DownloadJsonKind::Binary;
    }
    let parsed: Value = match serde_json::from_str(trimmed) {
        Ok(parsed) => parsed,
        Err(_) => return DownloadJsonKind::Binary, // 截断/不完整 JSON 不当误判依据
    };
    let is_queued = parsed.get("queued").and_then(Value::as_bool) == Some(true)
        || parsed
            .get("code")
            .and_then(Value::as_str)
            .map(|code| code.eq_ignore_ascii_case("queued"))
            .unwrap_or(false);
    if is_queued {
        let poll_path = ["poll", "poll_url", "pollUrl"]
            .iter()
            .find_map(|key| parsed.get(*key).and_then(Value::as_str))
            .unwrap_or_default()
            .to_string();
        return DownloadJsonKind::Queued { poll_path };
    }
    DownloadJsonKind::OtherJson
}

// 相对 poll 路径拼到站点 base；绝对 URL 原样返回。
fn resolve_poll_url(base: &str, poll_path: &str) -> String {
    if poll_path.starts_with("http://") || poll_path.starts_with("https://") {
        return poll_path.to_string();
    }
    format!("{}/{}", base.trim_end_matches('/'), poll_path.trim_start_matches('/'))
}

// 从防误判错误文本里取 poll 路径：错误由 finish_download 生成，格式固定。
fn poll_path_from_error(error_text: &str) -> Option<String> {
    let marker = "排队 JSON，poll=";
    let rest = error_text.split_once(marker)?.1;
    let path = rest.trim();
    if path.is_empty() { None } else { Some(path.to_string()) }
}

// 从 ready 响应取真实直链：兼容常见字段，取不到返回 None（上层记完整响应日志）。
// 判断排队轮询响应是否就绪。
// 需求：站点 ready 响应形如 {"ready":true,"state":"idle","reason":"ok"}，不含直链字段；
//       真实文件由原 download URL 重新请求获得，故只需判断 ready 布尔值。
fn parsed_ready(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|parsed| parsed.get("ready").and_then(Value::as_bool))
        .unwrap_or(false)
}

// 下载结果：业务层据此决定后续动作，不必知道底层通道。
// Downloaded  → 记去重、按配置删消息
// NeedsManual → 不删消息（消息要留着供链接下载），提示用户手动处理
pub enum DownloadOutcome {
    Downloaded(usize),
    NeedsManual { url: Option<String>, reason: String },
}

// 拼大文件手动下载链接。纯函数便于单测；username 去掉可能的 @ 前缀与首尾空白。
// 需求：Bot API 下不了大文件，需给出 t.me 公开消息链接供外部下载器使用。
// 思路：只做字符串拼接，不碰网络与配置；message_id 来自触发下载的那条消息。
fn manual_link(public_username: &str, message_id: i64) -> String {
    format!(
        "https://t.me/{}/{}",
        public_username.trim().trim_start_matches('@'),
        message_id
    )
}

// 解析站运行健康度：记录惩罚期、轮转游标、每站上次解析时刻（冷却）。
// 需求：动态判定"体验"——某站报错/限流就临时降权，恢复后回到原优先级，不永久剔除。
// 思路：三项状态都用 Mutex 保护、进程内共享、不持久化：
//       惩罚期按站、轮转游标按优先级分组、上次解析时刻按站。
#[derive(Default)]
pub struct ResolverHealth {
    penalized_until: Mutex<HashMap<String, Instant>>,
    rotation_cursors: Mutex<HashMap<u8, usize>>,
    last_resolve: Mutex<HashMap<String, Instant>>,
}

impl ResolverHealth {
    // 站点失败：降权指定时长（由错误工厂决定，限流 15min / 5xx 5min / 断流 1min）。
    fn penalize(&self, base: &str, duration: Duration) {
        if let Ok(mut map) = self.penalized_until.lock() {
            map.insert(base.to_string(), Instant::now() + duration);
        }
    }
    // 站点是否在惩罚期。
    fn is_penalized(&self, base: &str) -> bool {
        self.penalized_until
            .lock()
            .ok()
            .and_then(|map| map.get(base).copied())
            .map(|until| Instant::now() < until)
            .unwrap_or(false)
    }

    // 某站是否仍在自己的冷却期：间隔来自站点配置 interval_ms，未解析过的站不冷却。
    fn cooldown_remaining(&self, site: &ResolverSite) -> Duration {
        if site.interval_ms == 0 { return Duration::ZERO; }
        let last = self.last_resolve.lock().ok().and_then(|map| map.get(&site.base).copied());
        let Some(last) = last else { return Duration::ZERO; };
        Duration::from_millis(site.interval_ms).saturating_sub(last.elapsed())
    }

    // 标记某站"刚发起解析"，冷却起点取真实请求时刻。
    pub fn mark_resolved(&self, base: &str) {
        if let Ok(mut map) = self.last_resolve.lock() {
            map.insert(base.to_string(), Instant::now());
        }
    }

    // 按优先级选站并返回需要等待的冷却时间：冷却中的站跳过，全站冷却时等最早可用站。
    pub fn pick(&self, sites: &[ResolverSite]) -> Option<(ResolverSite, Duration)> {
        if sites.is_empty() { return None; }
        let mut max_priority = sites.iter().map(|site| site.priority).max()?;
        let mut earliest_cooling: Option<(ResolverSite, Duration)> = None;
        loop {
            let available: Vec<&ResolverSite> = sites
                .iter()
                .filter(|site| site.priority == max_priority && !self.is_penalized(&site.base))
                .collect();
            if !available.is_empty() {
                let ready: Vec<&ResolverSite> = available
                    .iter()
                    .copied()
                    .filter(|site| self.cooldown_remaining(site).is_zero())
                    .collect();
                if !ready.is_empty() {
                    let mut cursors = self.rotation_cursors.lock().ok()?;
                    let cursor = cursors.entry(max_priority).or_insert(0);
                    if *cursor >= ready.len() { *cursor = 0; }
                    let chosen = ready[*cursor];
                    *cursor += 1;
                    return Some((chosen.clone(), Duration::ZERO));
                }
                // 该组全在冷却：记录等待最短者，继续检查更低优先级组有没有现成可用站。
                for site in available {
                    let remaining = self.cooldown_remaining(site);
                    if earliest_cooling.as_ref().map(|(_, best)| remaining < *best).unwrap_or(true) {
                        earliest_cooling = Some((site.clone(), remaining));
                    }
                }
            }
            if max_priority == 0 { break; }
            max_priority -= 1;
        }
        if let Some(cooling) = earliest_cooling { return Some(cooling); }
        // 全部站点都在惩罚期：保持原兜底，返回最高优先级站保证至少试一次。
        let fallback = sites.iter().max_by_key(|site| site.priority)?;
        Some((fallback.clone(), Duration::ZERO))
    }
}

// 从 json_same_host 协议站点响应取直链：POST /api/file-info 返回 file-info，
// GET /api/download?url=&token= 是直链，拼好后返回。
// 需求：该协议两步：先拿签名 token，再拼 download 端点；返回完整可下载 URL。
fn direct_from_json_same_host(body: &str, telegram_link: &str) -> Option<String> {
    let parsed: Value = serde_json::from_str(body).ok()?;
    let token = parsed.get("token")?.as_str()?;
    if token.is_empty() { return None; }
    Some(format!(
        "/api/download?url={}&token={}",
        urlencode(telegram_link),
        urlencode(token)
    ))
}

// 从 form_token 协议站点响应取直链：{"success":true,"data":{"data":{"link":"..."}}}
fn direct_from_form_token(body: &str) -> Option<String> {
    let parsed: Value = serde_json::from_str(body).ok()?;
    if parsed.get("success") != Some(&Value::Bool(true)) { return None; }
    let link = parsed
        .get("data")
        .and_then(|d| d.get("data").or_else(|| Some(d)))
        .and_then(|d| d.get("link"))
        .and_then(Value::as_str)?;
    if link.is_empty() { None } else { Some(link.to_string()) }
}

// 从解析响应提取文件预期字节数，供提交前严格校验。
// 需求：org file-info 响应带 "size"/"file_size"；net proxy.php 响应 data.data 带 "file_size"/"size"。
// 思路：只认 JSON 数字（as_u64），跳过字符串/负数/0；取不到返回 None，表示"该站未给 size"，
//       此时 finish_download 跳过大小校验（兼容拿不到 size 的站点，不误伤正常下载）。
fn extract_expected_size(body: &str) -> Option<u64> {
    let parsed: Value = serde_json::from_str(body).ok()?;
    let positive = |value: Option<&Value>| -> Option<u64> {
        let size = value?.as_u64()?;
        if size > 0 { Some(size) } else { None }
    };
    if let Some(size) = positive(parsed.get("size").or_else(|| parsed.get("file_size"))) {
        return Some(size);
    }
    let data = parsed.get("data")?;
    let inner = data.get("data").unwrap_or(data);
    positive(inner.get("file_size").or_else(|| inner.get("size")))
}

// 换站时是否必须丢弃旧 .part 从头下载，而不是用 -C - 续传。
// 需求：换站后字节流可能不同（同一文件不同站编码/切分不一致），
//       旧 .part 与新的 expected_size 不一致时必须从头，不能拼出一个损坏文件。
// 思路：新 size 已知、旧 .part 已 >= 新 size（说明是其它版本/已下完）→ 从头；
//       前后两站都记录了 size 且不一致 → 从头；否则（size 一致、part 未满，或任一侧未知）→ 允许续传。
fn should_restart_part(part_size: u64, new_expected: Option<u64>, last_expected: Option<u64>) -> bool {
    let Some(new_size) = new_expected else {
        return false; // 新站没给 size，沿用现有续传行为
    };
    if part_size >= new_size {
        return true; // .part 已满或超出，绝不能续传
    }
    matches!((last_expected, new_expected), (Some(old), Some(new)) if old != new)
}

// 统一解析入口：按配置里的 protocol 分派到具体协议实现，把 t.me 链接换成直链。
// 需求：不同解析站协议不同（REST/JSON 或 token+表单），对调用方透明；代码不读站点地址特征。
// 思路：protocol 由配置文件显式给出；失败返回 Err，由调用方对站点降权并换站。
async fn resolve_via_site(
    client: &reqwest::Client,
    site: &ResolverSite,
    telegram_link: &str,
) -> AnyResult<(String, Option<u64>)> {
    let base = site.base.trim_end_matches('/');
    match site.protocol {
        ResolverProtocol::JsonSameHost => resolve_json_same_host(client, base, telegram_link).await,
        ResolverProtocol::FormToken => resolve_form_token(client, base, telegram_link).await,
    }
}

// json_same_host：POST /api/file-info → token → 拼 /api/download 直链（相对路径，补 base）。
async fn resolve_json_same_host(
    client: &reqwest::Client,
    base: &str,
    telegram_link: &str,
) -> AnyResult<(String, Option<u64>)> {
    // 解析站可能用 CF 挑战要求真实浏览器 UA，避免被判成脚本。
    let common = |builder: reqwest::RequestBuilder| {
        builder
            .header("User-Agent", RESOLVER_UA)
            .header("X-Requested-With", "fetch")
            .header("Referer", format!("{}/", base))
            .header("Origin", base)
    };
    let response = common(client.post(&format!("{}/api/file-info", base)))
        .header("Content-Type", "application/json")
        .body(format!(
            "{{\"url\":\"{}\",\"turnstileToken\":\"\"}}",
            telegram_link.replace('"', "")
        ))
        .send()
        .await
        .context("org file-info 请求失败")?;
    let body = response.text().await.context("读取 org file-info 失败")?;
    let expected_size = extract_expected_size(&body);
    // 解析失败时把站点原始响应体作为错误返回，让错误工厂能分类真实原因
    // （如确定性的内容不存在 = 不该当限流降权）。
    match direct_from_json_same_host(&body, telegram_link) {
        Some(path) => Ok((format!("{}{}", base, path), expected_size)),
        None => Err(anyhow!("org file-info 未返回直链，站点响应: {}", body)),
    }
}

// form_token：GET token → POST proxy.php → link。
async fn resolve_form_token(
    client: &reqwest::Client,
    base: &str,
    telegram_link: &str,
) -> AnyResult<(String, Option<u64>)> {
    let common = |builder: reqwest::RequestBuilder| {
        builder
            .header("User-Agent", RESOLVER_UA)
            .header("X-Requested-With", "fetch")
            .header("Referer", format!("{}/", base))
            .header("Origin", base)
    };
    let token_resp = common(client.get(&format!("{}/proxy.php?action=token", base)))
        .send()
        .await
        .context("net 取 token 失败")?;
    let token_body = token_resp.text().await.context("读取 net token 失败")?;
    let token: Value = serde_json::from_str(&token_body).context("net token 非 JSON")?;
    let token = token
        .get("token")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("net 未返回 token"))?;
    let post_resp = common(client.post(&format!("{}/proxy.php", base)))
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(format!(
            "telegram_link={}&rt={}&hp=",
            urlencode(telegram_link),
            urlencode(token)
        ))
        .send()
        .await
        .context("net 解析请求失败")?;
    let post_body = post_resp.text().await.context("读取 net 解析响应失败")?;
    let expected_size = extract_expected_size(&post_body);
    match direct_from_form_token(&post_body) {
        Some(link) => Ok((link, expected_size)),
        None => Err(anyhow!("net proxy.php 未返回直链，站点响应: {}", post_body)),
    }
}

// 最小 URL 编码：把需要百分号编码的字符转掉，避免引入额外依赖。
// 需求：t.me 链接一般只含 : / . - 数字字母，token 含 . 与十六进制，均安全；仍处理空格与常见特殊字符。
// 思路：逐字节编码非 unreserved 字符，够用且不引依赖。
fn urlencode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{:02X}", byte)),
        }
    }
    out
}

// 从直链 URL 或站点响应里提取过期时刻（Unix 秒）；取不到返回 None 由调用方用兜底 TTL。
// 需求：org/net 两站协议不同，直链里可能带秒级时间戳参数（expires/expire/ts/e 等），
//       站点响应也可能带 expires_in（相对秒数）；统一在这里尝试，不碰协议解析主体。
// 思路：先扫 URL query 里常见的时间戳键（10 位 Unix 秒直接用，13 位毫秒除以 1000），
//       再从响应 JSON 取 expires_in 加到当前时间；全部失败返回 None。
fn extract_expire_at(direct_url: &str, resolve_body: Option<&str>) -> Option<i64> {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_secs() as i64;
    // URL query 里的秒级时间戳参数：无 '?' 的直链没有 query，直接跳过这一段。
    if let Some(query) = direct_url.split_once('?').map(|(_, q)| q) {
        for pair in query.split('&') {
            let Some((key, value)) = pair.split_once('=') else { continue };
            if !matches!(key, "expires" | "expire" | "expire_at" | "expireAt" | "ts" | "e") {
                continue;
            }
            if let Ok(raw) = value.parse::<i64>() {
                // 10 位按秒、13 位按毫秒处理，避免把毫秒当秒得到一个几十年后的过期时间。
                let seconds = if raw > 10_000_000_000 { raw / 1000 } else { raw };
                if seconds > now {
                    return Some(seconds);
                }
            }
        }
    }
    // 响应 JSON 里的 expires_in：相对秒数，从当前时刻加上它。
    if let Some(body) = resolve_body {
        if let Ok(parsed) = serde_json::from_str::<Value>(body) {
            if let Some(secs) = parsed.get("expires_in").and_then(Value::as_i64) {
                if secs > 0 {
                    return Some(now + secs);
                }
            }
        }
    }
    None
}

// 当前 Unix 秒（与 dedup 的过期判断基准一致，取不到时间时回退 0）。
fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// 大小分流判定：已知超过 Bot API 上限（20MB）→ 跳过 Bot API 直接走解析站；
// 小文件或大小未知 → 先走 Bot API（不占解析队列）。
fn skip_bot_api_for(known_size: Option<u64>) -> bool {
    const BOT_API_FILE_LIMIT: u64 = 20 * 1024 * 1024;
    known_size.map(|n| n > BOT_API_FILE_LIMIT).unwrap_or(false)
}

// 统一下载入口。
// 需求：小文件直接下，大文件给出可手动下载的线索；调用方不关心走哪条通道。
// 通道探测顺序（信息量从高到低）：
//   1. bot_api   —— 直接 getFile + 下载，最快；文件大小在 20MB 内时走这条
//   2. resolver   —— Bot API 失败 + 配了 RESOLVER_BASE + 公开 username：自动把 t.me 链接交给解析站换直链并下载
//   3. public_link —— 上面都不行时，返回 t.me/<username>/<message_id> 供用户手动处理
// 思路：逐通道尝试，失败继续下一个；全部拿不到时返回 NeedsManual{url:None}，不抛错给业务层。
pub async fn download(
    client: &reqwest::Client,
    // 解析站/直链下载用直连 client（不走代理）：Telegram 需要代理，但解析站经代理
    // 节点 IP 会被 Cloudflare 拦成 403（实测免费节点全 403），本机直连解析站可用。
    resolver_client: &reqwest::Client,
    api_base: &str,
    file_id: &str,
    unique_id: &str,
    message_id: i64,
    known_size: Option<u64>,
    public_username: &str,
    resolver_sites: &[ResolverSite],
    health: &ResolverHealth,
    coordinator: &DownloadCoordinator,
    download_dir: &Path,
    save_path: &Path,
    _resume: bool,
) -> AnyResult<DownloadOutcome> {
    // 大小分流：已知超过 Bot API 上限（getFile 仅支持 ≤20MB）的大文件，
    // 直接跳过 Bot API 走解析站——避免大文件白试一次 getFile 并堵在解析队列；
    // 小文件与未知大小仍先走 Bot API（小文件直接下完，不占解析队列）。
    // 需求：批量转发时小文件不再排队等大文件解析，大小由消息本身决定。
    let skip_bot_api = skip_bot_api_for(known_size);
    if skip_bot_api {

        tracing::info!(
            channel = "resolver",
            size_bytes = known_size.unwrap_or(0),
            "已知大文件，跳过 Bot API 直接走解析站"
        );
    }
    // 通道 1：Bot API 直下。
    // 小文件优先走 Bot API（不占解析额度）；超时/网络抖动等瞬时失败重试 2 次
    // （file is too big 是确定性失败，不重试）；全失败才降级解析站并记录原因。
    let bot_api_result = if skip_bot_api {
        Err(anyhow!("file is too big: {} bytes", known_size.unwrap_or(0)))
    } else {
        let mut result = api::download_file(client, api_base, file_id, save_path, 1).await;
        for attempt in 1..=2u32 {
            match &result {
                Ok(_) => break,
                Err(err) => {
                    // 超过 20MB 的已在 skip_bot_api_for 之前跳过，走到这里的失败都是瞬时错误，直接重试。
                    tracing::warn!(attempt, error = %format!("{:#}", err), "Bot API 下载失败，重试");
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
            result = api::download_file(client, api_base, file_id, save_path, attempt + 1).await;
        }
        result
    };
    match bot_api_result {
        Ok(size) => {
            tracing::info!(channel = "bot_api", "下载路径");
            return Ok(DownloadOutcome::Downloaded(size));
        }
        Err(err) => {
            // 已知大文件跳过 Bot API 时上面已记过原因，不重复告警；其余失败记录原因。
            if !skip_bot_api {
                tracing::warn!(error = %format!("{:#}", err), "Bot API 下载失败，降级尝试解析站");
            }
            // 通道 2：自动解析站（多站 + 优先级 + 同级随机 + 动态健康度）。
            // 需求：限制少体验好的站优先；某站报错/限流就临时降权并换下一个站。
            // 思路：逐个候选站尝试（每次重新 pick，跳过惩罚期站点），成功即返回；全失败才降级手动链接。
            if !resolver_sites.is_empty() && !public_username.trim().is_empty() {
                let telegram_link = manual_link(public_username, message_id);
                // 缓存复用：解析前先看同一文件是否有未过期的直链，命中则跳过解析，
                // 直接走 curl 下载，保住解析站每日有限的免费额度。
                // 缓存键用 file_id：它在调用方（tasks.rs）稳定传入，且与解析站的 t.me 链接一一对应，
                // 同一文件重复下载时命中同一条缓存记录。
                let cache_key = file_id;
                // 换站字节流一致性：记录上一站给出的 size，供新站比较后决定是否清 .part 重下。
                let mut last_expected_size: Option<u64> = None;
                if let Some(cached) = coordinator.get_cached_link(cache_key) {
                    // 缓存命中：不再单独打"下载路径"，开始尝试事件里带 cache=hit 与站点信息。
                    match download_via_curl_blocking(
                        "",
                        &cached.url,
                        save_path,
                        unique_id,
                        download_dir,
                        "cached",
                        cached.size,
                        "resolver",
                        None,
                        "hit",
                        None,
                        None,
                    ).await {
                        Ok(bytes_written) => {
                            return Ok(DownloadOutcome::Downloaded(bytes_written));
                        }
                        Err(cache_err) => {
                            // 缓存直链失效（过期/被删）不能让整次下载失败，落到解析站重新换链。
                            eprintln!("[large-file-source] 缓存直链下载失败，转解析站重新解析: {:#}", cache_err);
                        }
                    }
                } else if let Some(partial) = coordinator.get_partial_link(cache_key) {
                    // 中断快照复用：重转/重启时没有成功缓存，就用上次断流前存下的直链接着下。
                    // 需求：.part 与直链要配对保留，否则用户重新转发只能从头下。
                    // 部分缓存：partial_bytes 并入"开始下载尝试"日志，避免丢失续传诊断信息。
                    match download_via_curl_blocking(
                        "",
                        &partial.url,
                        save_path,
                        unique_id,
                        download_dir,
                        "partial",
                        partial.size,
                        "resolver",
                        None,
                        "partial",
                        None,
                        Some(partial.partial_bytes),
                    ).await {
                        Ok(bytes_written) => {
                            return Ok(DownloadOutcome::Downloaded(bytes_written));
                        }
                        Err(cache_err) => {
                            eprintln!("[large-file-source] 中断直链续传失败，转解析站重新解析: {:#}", cache_err);
                        }
                    }
                }
                // 尝试次数上限 = 站点数，避免无限循环。
                // 解析串行：全局 Semaphore(1) 保证同时只有 1 个解析请求在飞。
                // 关键：选站(pick)必须放在锁内——先拿锁，再看各站当前冷却/惩罚状态来选站、
                //       等冷却、标记，全程持锁。若在锁外 pick，多个并发任务会读到同一份过期状态，
                //       都选中同一站且都认为"不用等"，导致连续请求同一站、冷却/轮转全部失效。
                // 注意：只在调用解析站时持锁，缓存命中与直链下载不占锁（下载可并行）。
                for _ in 0..resolver_sites.len() {
                    let direct = {
                        let _permit = resolve_semaphore().acquire().await;
                        // 锁内重新选站：此刻其它任务已释放锁，状态是最新的。
                        let Some((site, cooldown)) = health.pick(resolver_sites) else { break };
                        let base = site.base.as_str();
                        let priority = site.priority;
                        // 全站都在冷却时 pick 返回冷却最短的站 + 需等待时长；持锁等它冷却完。
                        if !cooldown.is_zero() {
                            tokio::time::sleep(cooldown).await;
                        }
                        // 等完再标记：确保同站下一次 pick 能看到本次解析时刻。
                        health.mark_resolved(base);
                        // 冷却起点日志：打在 mark 之后、HTTP 请求之前，用于精确核对同一站的
                        // 两次真实发起间隔是否 ≥ interval_ms（"解析出直链"是完成时刻，含解析耗时差，不能直接比）。
                        tracing::info!(
                            channel = "resolver",
                            site = %base,
                            priority,
                            interval_ms = site.interval_ms,
                            "发起解析（冷却起点）"
                        );
                        match resolve_via_site(resolver_client, &site, &telegram_link).await {
                            Ok((direct, expected_size)) => {
                                // "解析通道成功"已合并进下载阶段的"开始下载尝试"事件。
                                (direct, expected_size, site.clone())
                            }
                            Err(parse_err) => {
                                // 站点原始响应体已在错误文本里，工厂据此分类真实原因
                                // （如 post no longer exists = InvalidLink，不该当限流降权）。
                                let text = format!("{:#}", parse_err);
                                let (kind, action) = error_policy::handle(&text);
                                tracing::warn!(site = %base, kind = %kind, error = %text, "解析站解析失败");
                                apply_action(health, &base, action);
                                continue;
                            }
                        }
                    }; // permit 释放：后面的下载不占解析锁，可并行
                    let (direct, expected_size, site) = direct;
                    let base = site.base.as_str();
                    let priority = site.priority;

                    // 换站续传保护：新站 size 已知时，旧 .part 已到/超过新 size，或前后两站 size 不一致，
                    // 说明字节流版本不同，清掉 .part 从头下载；size 一致（或未知）才沿用 -C - 续传。
                    let part_size = part_file_size_for_path(save_path).unwrap_or(0);
                    if should_restart_part(part_size, expected_size, last_expected_size) {
                        tracing::warn!(
                            channel = "resolver",
                            site = %base,
                            part_size,
                            expected_size = expected_size.unwrap_or(0),
                            last_expected_size = last_expected_size.unwrap_or(0),
                            "换站大小不一致，清空 .part 从头下载"
                        );
                        let _ = std::fs::remove_file(&part_path_for(save_path));
                    }
                    last_expected_size = expected_size.or(last_expected_size);

                    let expire_at = extract_expire_at(&direct, None)
                        .unwrap_or_else(|| now_unix_secs() + DEFAULT_LINK_TTL_SECS);
                    // "解析出直链"合并进"开始下载尝试"：完整 URL 只在 DEBUG 输出，
                    // 不再每条 INFO 都带（token/签名不进常规日志）。
                    match download_via_curl_blocking(
                        "",
                        &direct,
                        save_path,
                        unique_id,
                        download_dir,
                        &base,
                        expected_size,
                        "resolver",
                        Some(priority),
                        "miss",
                        Some(expire_at),
                        None,
                    ).await {
                        Ok(bytes_written) => {
                            // 解析成功且下载完成：把直链与过期时刻存进缓存，下次同文件直接复用。
                            coordinator.save_link(cache_key, direct.clone(), expire_at, expected_size);
                            return Ok(DownloadOutcome::Downloaded(bytes_written));
                        }
                        Err(err) => {
                            // 解析到直链但没下完：立刻把直链与 .part 断点存成快照，供下次续传。
                            // 需求：中断后直链不能丢；保存时不能顶掉已有的成功缓存。
                            let partial_bytes = part_file_size_for_path(save_path).unwrap_or(0);
                            coordinator.save_partial_link(
                                cache_key,
                                direct.clone(),
                                expire_at,
                                partial_bytes,
                                expected_size,
                            );
                            // org 排队协议：下载响应是 queued JSON 时，原 URL 只是排队入口。
                            // 需求：轮询 poll 到 ready 后取真实直链重新下载，并把真实直链写缓存。
                            // 思路：轮询在解析锁外、不计粗粒度降权；失败按错误工厂分类换站。
                            let error_text = format!("{:#}", err);
                            if matches!(site.protocol, ResolverProtocol::JsonSameHost) {
                                if let Some(poll_path) = poll_path_from_error(&error_text) {
                                    let poll_url = resolve_poll_url(base, &poll_path);
                                    match poll_queued_download(resolver_client, &poll_url, message_id).await {
                                        Ok(()) => {
                                            // 排队就绪：重新请求原 download URL（token 已指向准备好的文件），
                                            // poll 响应本身不含直链字段。
                                            let real_direct_owned = direct.clone();
                                            match download_via_curl_blocking(
                                                "",
                                                &direct,
                                                save_path,
                                                unique_id,
                                                download_dir,
                                                &base,
                                                expected_size,
                                                "resolver",
                                                Some(priority),
                                                "queued_poll",
                                                Some(expire_at),
                                                None,
                                            ).await {
                                                Ok(bytes_written) => {
                                                    // 排队就绪后的真实直链可能与首次解析的不同：过期时间从真实直链
                                                    // 自身的时间戳提取能实际查到就不猜；取不到才回退首次的值。
                                                    let real_expire_at = extract_expire_at(&real_direct_owned, None)
                                                        .unwrap_or(expire_at);
                                                    coordinator.save_link(
                                                        cache_key,
                                                        real_direct_owned,
                                                        real_expire_at,
                                                        expected_size,
                                                    );
                                                    return Ok(DownloadOutcome::Downloaded(bytes_written));
                                                }
                                                Err(poll_download_err) => {
                                                    // 失败日志已由 download_via_curl_blocking 统一输出（带 duration/kind/error），
                                                    // 这里只做错误分类与降权业务，不再重复打 warn。
                                                    let text = format!("{:#}", poll_download_err);
                                                    let (_kind, action) = error_policy::handle(&text);
                                                    apply_action(health, &base, action);
                                                    continue;
                                                }
                                            }
                                        }
                                        Err(poll_err) => {
                                            let text = format!("{:#}", poll_err);
                                            let (kind, action) = error_policy::handle(&text);
                                            tracing::warn!(site = %base, kind = %kind, error = %text, "排队轮询失败");
                                            apply_action(health, &base, action);
                                            continue;
                                        }
                                    }
                                }
                            }
                            // 直链下载失败：错误工厂分类（429/5xx/curl18/确定性），
                            // 按 Action 决定降权时长与是否换站；InvalidLink 不降权（换站无用）。
                            // 失败日志已由 download_via_curl_blocking 统一输出，这里只做分类与降权业务。
                            let text = error_text;
                            let (_kind, action) = error_policy::handle(&text);
                            apply_action(health, &base, action);
                        }
                    }
                }
            }
            // 通道 3：公开消息链接。仅当配置了 username 才能拼出可手动下载的链接。
            // 思路：username 缺失时不能编造链接，返回 None 让业务层知道"没有可用兜底"。
            if !public_username.trim().is_empty() {
                tracing::info!(channel = "public_link", "下载路径");
                return Ok(DownloadOutcome::NeedsManual {
                    url: Some(manual_link(public_username, message_id)),
                    reason: err.to_string(),
                });
            }
            println!("[large-file-source] no-channel");
            return Ok(DownloadOutcome::NeedsManual {
                url: None,
                reason: err.to_string(),
            });
        }
    }
}

// 在阻塞线程池执行 curl，避免同步下载占住 tokio worker。
// 需求：curl 的 Command::output() 会阻塞调用线程；下载直接跑在 worker 上时，
//       多个大文件并发就能占满 worker，使定时删除/状态回复等异步任务无线程可用。
// 思路：spawn_blocking 把阻塞调用交给独立阻塞线程池；参数先转成 owned 值再移入闭包，
//       await 返回后错误分类、直链缓存、续传等原有逻辑保持不变。
async fn download_via_curl_blocking(
    proxy_url: &str,
    direct_url: &str,
    save_path: &Path,
    unique_id: &str,
    download_dir: &Path,
    site: &str,
    expected_size: Option<u64>,
    // 以下仅用于日志收敛：把外层的 channel/priority/cache/expire_at 传进来，
    // 与 url_host 一起在一条"开始下载尝试"里发全，避免同一尝试拆成多条流水账。
    channel: &str,
    priority: Option<u8>,
    cache: &str,
    expire_at: Option<i64>,
    // 部分缓存路径独有字段，并入"开始下载尝试"避免丢失诊断信息。
    partial_bytes: Option<u64>,
) -> AnyResult<usize> {
    let owned_proxy = proxy_url.to_string();
    let owned_url = direct_url.to_string();
    let owned_save_path = save_path.to_path_buf();
    let owned_site = site.to_string();
    // 直链落盘：集中到 downloads/url/<unique_id>.url，写前顺带清理过期文件。
    // 需求：完整 URL（含 token）不进日志，手动复制改看 .url 文件；失败也不删（保留供续传）。
    // 覆盖写：每次拿到新直链都更新；写失败只告警不中断下载（诊断增强不影响业务）。
    write_direct_url_file(download_dir, unique_id, direct_url);
    // url_host 只取直链主机（不带 token/签名），供日志按站统计。
    let url_host = extract_url_host(direct_url);
    // 开始尝试：合并原"解析通道成功/解析出直链/curl 开始下载"三条流水账为一条语义事件。
    // 完整 URL（含 token/签名）不进 INFO，降到 DEBUG 仅在需要排查直链本身时开启。
    tracing::info!(
        channel,
        site = %owned_site,
        priority,
        cache,
        url_host = %url_host,
        expire_at,
        partial_bytes,
        "开始下载尝试"
    );
    tracing::debug!(url = %direct_url, "开始下载尝试的完整直链（含签名，DEBUG 才输出）");
    // 计时起点紧贴 spawn_blocking：只覆盖 curl 子进程执行，不含解析/间隔/换站等待。
    let started_at = Instant::now();
    let outcome = tokio::task::spawn_blocking(move || {
        curl_download(&owned_proxy, &owned_url, &owned_save_path, expected_size)
    })
    .await
    .context("curl 阻塞任务被取消")?;
    let duration_ms = started_at.elapsed().as_millis() as u64;
    match &outcome {
        Ok(bytes_written) => {
            let speed_mbps = transfer_speed_mbps(*bytes_written, duration_ms);
            // 下载完成：合并原"curl 下载完成/下载路径"两条为一条，带上通道/站点/缓存/主机/大小/耗时/速度。
            tracing::info!(
                channel,
                site = %owned_site,
                priority,
                cache,
                url_host = %url_host,
                size_bytes = *bytes_written,
                duration_ms,
                speed_mbps,
                "下载完成"
            );
        }
        Err(err) => {
            // 下载尝试失败：合并原"curl 下载失败/直链下载失败"两条为一条。
            // kind 用与外层相同的 error_policy::handle 分类（纯函数，无副作用）；
            // 外层仍独立调用 handle 拿 action 做降权/换站，业务判断完全不动。
            let text = format!("{:#}", err);
            let (kind, _action_for_log_only) = error_policy::handle(&text);
            tracing::warn!(
                channel,
                site = %owned_site,
                cache,
                url_host = %url_host,
                kind = %kind,
                duration_ms,
                error = %text,
                "下载尝试失败"
            );
        }
    }
    outcome
}

// 轮询排队中的下载任务，直到 ready 或超时。
// 需求：org 改为异步排队，blocked/server_busy 属正常排队不能当错误降权；
//       只有超过总超时才判失败换站，避免无限等待。
// 思路：按固定间隔 GET poll 地址；ready=true 即返回 Ok——此时真实文件由原 download URL
//       重新请求获得（站点已就绪），poll 响应本身不含直链字段，不能从它取 url。
//       明确 expired/404 时立即失败。
async fn poll_queued_download(
    client: &reqwest::Client,
    poll_url: &str,
    _message_id: i64,
) -> AnyResult<()> {
    let started = Instant::now();
    loop {
        if started.elapsed() >= QUEUE_POLL_TOTAL_TIMEOUT {
            return Err(anyhow!("排队下载轮询超时（{} 秒）", QUEUE_POLL_TOTAL_TIMEOUT.as_secs()));
        }
        let response = client
            .get(poll_url)
            .header("User-Agent", RESOLVER_UA)
            .send()
            .await
            .context("排队状态轮询请求失败")?;
        let status = response.status();
        let body = response.text().await.context("读取排队状态响应失败")?;
        let lower = body.to_ascii_lowercase();
        if status.as_u16() == 404 || lower.contains("expired") || lower.contains("not found") {
            return Err(anyhow!("排队任务已失效: {}", body));
        }
        // ready=true 即就绪：真实文件需重新请求原 download URL（token 已指向准备好的文件）。
        // 站点实测 poll 响应只有 {"ready":true,"state":"idle","reason":"ok"}，不含直链字段，
        // 不能从响应取 url 后继续轮询——那样会在 ready 状态空转直到超时。
        let is_ready = parsed_ready(&body);
        if is_ready {
            tracing::info!(
                channel = "resolver",
                poll_url,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "排队就绪，重新请求原下载链接"
            );
            return Ok(());
        }
        tracing::info!(
            channel = "resolver",
            poll_url,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "排队中，响应={}",
            body
        );
        tokio::time::sleep(QUEUE_POLL_INTERVAL).await;
    }
}

// 从直链提取主机部分：日志只记 host，避免把带签名的完整 URL 写进统计日志。
fn extract_url_host(url: &str) -> String {
    let after_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let host = after_scheme.split('/').next().unwrap_or(after_scheme);
    let host = host.split('@').last().unwrap_or(host);
    host.split(':').next().unwrap_or(host).to_string()
}

// MB/s = 字节数 / 秒；耗时为 0 时避免除零，按 0 记。
fn transfer_speed_mbps(size_bytes: usize, duration_ms: u64) -> f64 {
    if duration_ms == 0 {
        return 0.0;
    }
    size_bytes as f64 / (duration_ms as f64 / 1000.0) / (1024.0 * 1024.0)
}

// 下载直链：委托给 curl 完成，传输中断时从 .part 断点续传而非从头下。
// 需求：大文件用 reqwest/rustls 容易卡死；curl 对目标 CDN 可靠且支持 Range。
// 思路：不再依赖 resume 参数——只要 .part 存在且非空就带 -C -；curl18/56 断流时
//       在同一个 .part 上有限次续传，5xx/429 立刻失败交上层换站；成功后 rename。
fn curl_download(
    proxy_url: &str,
    direct_url: &str,
    save_path: &Path,
    expected_size: Option<u64>,
) -> AnyResult<usize> {
    let part_path = part_path_for(save_path);
    let mut curl_attempts = 0usize;

    loop {
        curl_attempts += 1;
        let resume_from_part = part_file_size(&part_path).unwrap_or(0) > 0;
        let output = build_curl_command(proxy_url, direct_url, &part_path, resume_from_part)
            .output()
            .context("执行 curl 失败（curl 是否在 PATH 中？）")?;

        if output.status.success() {
            return finish_download(&part_path, save_path, expected_size);
        }

        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        // curl(33) = Range 不被服务端支持：清掉残留 .part 从头下，避免死循环卡在 -C -。
        // 需求：换站后新直链可能不支持 Range，此时必须从零完整下载。
        if resume_from_part && curl_error_codes(&stderr).contains(&33) {
            tracing::warn!(error = %stderr, "直链不支持 Range，清空 .part 从头下载");
            let _ = std::fs::remove_file(&part_path);
            continue;
        }

        // 只重试传输层断流：18=长度不符，56=接收失败；HTTP 5xx/429 立即返回让上层换站。
        // 需求：裸 --retry 每次从头下，大文件会反复归零；这里在同一 .part 上续接。
        if curl_attempts < CURL_TRANSFER_RETRY_LIMIT && is_resumable_transfer_error(&stderr) {
            tracing::warn!(
                attempt = curl_attempts,
                error = %stderr,
                "传输中断，从 .part 断点重试"
            );
            std::thread::sleep(std::time::Duration::from_millis(CURL_RETRY_DELAY_MS));
            continue;
        }

        return Err(anyhow!("curl 下载失败: {}", stderr));
    }
}

// 构造单次 curl 请求：参数用数组传递避免 shell 注入；是否带 -C - 只看 .part 当前大小。
// 需求：resume 状态字段可能漏传/误传，物理 .part 才是唯一可靠的续传依据。
fn build_curl_command(
    proxy_url: &str,
    direct_url: &str,
    part_path: &Path,
    resume_from_part: bool,
) -> std::process::Command {
    let mut command = std::process::Command::new("curl");
    command
        .arg("-fLsS")
        .arg("--http1.1")
        .arg("--connect-timeout")
        .arg(CURL_CONNECT_TIMEOUT_SECS.to_string())
        .arg("--max-time")
        .arg(CURL_MAX_TIME_SECS.to_string());
    if resume_from_part {
        command.arg("-C").arg("-");
    }
    command.arg("-o").arg(part_path);
    if !proxy_url.trim().is_empty() {
        command.arg("--proxy").arg(proxy_url);
    } else {
        // 直连：curl 会读取环境变量代理（进程由 dotenvy 注入 HTTPS_PROXY），
        // 经代理会被 Cloudflare 拦成 403，所以子进程里清掉这些变量并显式禁用代理。
        for name in [
            "http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
        ] {
            command.env_remove(name);
        }
        command.arg("--noproxy").arg("*");
    }
    command.arg(direct_url);
    command
}

// 从 .part 大小判断断点；读不到元数据时按无断点处理，不能误判成可续传。
fn part_file_size(part_path: &Path) -> Option<u64> {
    std::fs::metadata(part_path).ok().map(|meta| meta.len())
}

// 直链旁路目录：下载根目录下的 url/ 子目录，集中存放便于查找。
fn url_dir(download_dir: &Path) -> PathBuf {
    download_dir.join("url")
}

// 直链旁路文件：url/<file_unique_id>.url（稳定、不撞名，不同来源同名文件也独立）。
fn direct_url_path(download_dir: &Path, unique_id: &str) -> PathBuf {
    url_dir(download_dir).join(format!("{}.url", unique_id))
}

// 清理过期直链文件：读每个 .url 的 URL，从 URL 自身时间戳取 expire_at；已过期的删除。
// 需求：直链有寿命（通常2h），过期链接留着没用还会误导手动续传，写新直链时顺带清理。
fn cleanup_expired_urls(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    let now = now_unix_secs() as i64;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("url") {
            continue;
        }
        let Ok(content) = std::fs::read_to_string(&path) else { continue };
        let url = content.trim();
        // 取不到过期时间的保留（无法判定不删，避免误删有效链接）。
        if let Some(expire_at) = extract_expire_at(url, None) {
            if expire_at <= now {
                if let Err(err) = std::fs::remove_file(&path) {
                    tracing::warn!(?path, error = %err, "删除过期直链文件失败");
                } else {
                    tracing::debug!(?path, "已清理过期直链文件");
                }
            }
        }
    }
}

fn write_direct_url_file(download_dir: &Path, unique_id: &str, direct_url: &str) {
    let dir = url_dir(download_dir);
    if let Err(err) = std::fs::create_dir_all(&dir) {
        tracing::warn!(?dir, error = %err, "创建直链目录失败");
        return;
    }
    cleanup_expired_urls(&dir);
    let url_path = direct_url_path(download_dir, unique_id);
    if let Err(err) = std::fs::write(&url_path, format!("{}\n", direct_url)) {
        // URL 绝不进日志（含 token），只记路径与错误，绝不记 URL 内容。
        tracing::warn!(?url_path, error = %err, "写直链 .url 文件失败");
    }
}

fn part_path_for(save_path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.part", save_path.to_string_lossy()))
}

// 校验并提交下载结果：0 字节视为失败，.part 保留供下次续传；成功才 rename。
fn finish_download(part_path: &Path, save_path: &Path, expected_size: Option<u64>) -> AnyResult<usize> {
    let size = part_file_size(part_path)
        .with_context(|| format!("读取下载文件失败: {:?}", part_path))?;
    if size == 0 {
        return Err(anyhow!("直链下载得到 0 字节"));
    }
    // 防误判（所有协议通用）：响应是 JSON 时绝不提交为下载文件。
    // 需求：org HTTP200 返回 queued JSON 曾被当成 .zip 成功并提交，导致误删消息。
    // 思路：排队响应删除伪 .part 并带 poll 路径返回，由上层轮询真实直链；
    //       其它 JSON（错误/异常）同样删除伪 .part 判失败，错误工厂按 Unknown 换站。
    match sniff_download_json(part_path) {
        DownloadJsonKind::Queued { poll_path } => {
            let _ = std::fs::remove_file(part_path);
            return Err(anyhow!("下载响应为排队 JSON，poll={}", poll_path));
        }
        DownloadJsonKind::OtherJson => {
            let _ = std::fs::remove_file(part_path);
            return Err(anyhow!("下载响应为 JSON 而非文件，防误判拒绝提交"));
        }
        DownloadJsonKind::Binary => {}
    }
    // 提交前严格大小校验：站点给出 expected_size 时，实际字节数不一致就是错误文件。
    // 需求：部分下载/错站字节流/排队兜底都不能被 mark_done 并删原消息。
    // 思路：不符时删 .part（它不是有效断点，避免下次 -C - 续出损坏文件），返回错误交换站流程；
    //       None 表示解析站没给 size，跳过校验以兼容旧站点。
    if let Some(expected) = expected_size {
        if size != expected {
            let _ = std::fs::remove_file(part_path);
            return Err(anyhow!(
                "文件大小不符 expected={} actual={}",
                expected,
                size
            ));
        }
    }
    std::fs::rename(part_path, save_path)
        .with_context(|| format!("提交下载文件失败: {:?} -> {:?}", part_path, save_path))?;
    Ok(size as usize)
}

// 解析 curl(NN) 错误码：错误信息里可能混入多个码，按出现顺序全部返回。
fn curl_error_codes(error_text: &str) -> Vec<u16> {
    let lower = error_text.to_ascii_lowercase();
    lower
        .split("curl: (")
        .skip(1)
        .filter_map(|segment| segment.chars().take_while(|ch| ch.is_ascii_digit()).collect::<String>().parse::<u16>().ok())
        .collect()
}

// 只把传输层断流列为可续传重试；5xx/429 被 -f 转成 curl(22)，不能重试。
fn is_resumable_transfer_error(error_text: &str) -> bool {
    let codes = curl_error_codes(error_text);
    codes.contains(&18) || codes.contains(&56) || error_text.contains("transfer closed")
}

// 独立测试可调用的 .part 大小查询（与状态表快照字节数口径一致）。
fn part_file_size_for_path(save_path: &Path) -> Option<u64> {
    part_file_size(&part_path_for(save_path))
}

// ============================================================
// 单元测试：覆盖大文件手动下载链接的拼接。
// 运行环境：cargo test（纯字符串逻辑，无需网络）。
// 说明：测的是纯函数 manual_link，不测 download（那条链路涉及网络，属集成测试范畴）。
// ============================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    // 直链落盘：路径是 save_path 同目录同文件名 + .url；内容仅 URL 一行；覆盖写。
    // 需求：手动续传/复制时直接看 .url，不依赖日志（URL 含 token 不进常规日志）。
    #[test]
    fn direct_url_file_is_written_in_url_dir_and_overwritten() {
        let root = std::env::temp_dir().join(format!(
            "tg-dl-url-file-test-{}-{}",
            std::process::id(),
            TEST_URL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("创建临时目录失败");

        let unique_id = "AgADTestUniqueId";
        let url_path = direct_url_path(&root, unique_id);
        assert_eq!(url_path, root.join("url").join(format!("{}.url", unique_id)));

        let first_url = "https://dl.example/file?token=SECRET_ONE_-";
        write_direct_url_file(&root, unique_id, first_url);
        let content = std::fs::read_to_string(&url_path).expect(".url 文件应存在");
        assert_eq!(content.trim_end(), first_url, "内容应只有直链一行");
        assert_eq!(content.lines().count(), 1, "不应有多余行");

        let second_url = "https://dl.example/file?token=SECRET_TWO_-";
        write_direct_url_file(&root, unique_id, second_url);
        let content = std::fs::read_to_string(&url_path).expect(".url 文件应仍存在");
        assert_eq!(content.trim_end(), second_url, "覆盖写应更新为最新直链");

        let _ = std::fs::remove_dir_all(&root);
    }

    static TEST_URL_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

    // username 带 @ 前缀要去掉，message_id 原样进 URL。
    #[test]
    fn manual_link_strips_at_prefix() {
        assert_eq!(
            manual_link("@SomeGroup", 123),
            "https://t.me/SomeGroup/123"
        );
    }

    // username 首尾空白被 trim，不产生带空格的链接。
    #[test]
    fn manual_link_trims_whitespace() {
        assert_eq!(manual_link("  Group  ", 7), "https://t.me/Group/7");
    }

    // net 站成功响应：从嵌套 data.data.link 取出直链。
    #[test]
    fn direct_from_form_token_success_nested() {
        let body = r#"{"success":true,"data":{"data":{"link":"https://dl.example/d/abc"}}}"#;
        assert_eq!(direct_from_form_token(body), Some("https://dl.example/d/abc".to_string()));
    }

    // net 站结构扁平时也能取（兼容 data.link）。
    #[test]
    fn direct_from_form_token_success_flat() {
        let body = r#"{"success":true,"data":{"link":"https://dl.example/d/flat"}}"#;
        assert_eq!(direct_from_form_token(body), Some("https://dl.example/d/flat".to_string()));
    }

    // 失败响应不编造链接。
    #[test]
    fn direct_from_form_token_failure_returns_none() {
        assert_eq!(direct_from_form_token(r#"{"success":false}"#), None);
        assert_eq!(direct_from_form_token("not json"), None);
    }

    // org 站：从 file-info 的 token 拼 download 直链。
    #[test]
    fn direct_from_json_same_host_builds_download_url() {
        let body = r#"{"name":"a.zip","size":123,"token":"abc123"}"#;
        let path = direct_from_json_same_host(body, "https://t.me/ch/1").unwrap();
        assert!(path.starts_with("/api/download?url="));
        assert!(path.contains("token=abc123"));
    }

    // 健康度选站：优先高优先级；高优先级被降权后选次优先级。
    #[test]
    fn health_pick_prefers_high_priority_and_skips_penalized() {
        use super::ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |priority: u8, base: &str| ResolverSite {
            priority,
            base: base.to_string(),
            protocol: ResolverProtocol::JsonSameHost,
            interval_ms: 0,
        };
        let sites = vec![make(2, "high.example"), make(1, "low.example")];
        let health = ResolverHealth::default();
        assert_eq!(health.pick(&sites).unwrap().0.base, "high.example");
        // 把高优先级站降权，应改选低优先级。
        health.penalize("high.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "low.example");
    }

    // 轮转公共构造器：同优先级站点的顺序即配置顺序，pick 按该顺序依次选中。
    fn same_group_sites(bases: &[&str]) -> Vec<ResolverSite> {
        bases
            .iter()
            .map(|base| ResolverSite {
                priority: 1,
                base: base.to_string(),
                protocol: ResolverProtocol::FormToken,
            interval_ms: 0,
            })
            .collect()
    }

    // 两个同级站：按配置顺序 A→B→A 轮转，全组用完重置。
    #[test]
    fn health_pick_rotates_two_sites_in_order() {
        use super::ResolverHealth;
        let sites = same_group_sites(&["a.example", "b.example"]);
        let health = ResolverHealth::default();
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "b.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
    }

    // 三个同级站：A→B→C→A，游标到末尾后归零。
    #[test]
    fn health_pick_rotates_three_sites_and_resets() {
        use super::ResolverHealth;
        let sites = same_group_sites(&["a.example", "b.example", "c.example"]);
        let health = ResolverHealth::default();
        let chosen: Vec<String> = (0..4)
            .map(|_| health.pick(&sites).unwrap().0.base)
            .collect();
        assert_eq!(chosen, ["a.example", "b.example", "c.example", "a.example"]);
    }

    // 惩罚期站点跳过：A 被降权时只轮 B/C，恢复后按顺序回到 A。
    #[test]
    fn health_pick_skips_penalized_site_in_rotation() {
        use super::ResolverHealth;
        let sites = same_group_sites(&["a.example", "b.example", "c.example"]);
        let health = ResolverHealth::default();
        health.penalize("b.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "c.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
    }

    // 每站独立冷却：A 长冷却、B 短冷却，A 用过之后轮转自动跳过 A 选 B，不为 A 空等。
    #[test]
    fn health_pick_skips_site_in_cooldown() {
        use super::ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |base: &str, interval_ms: u64| ResolverSite {
            priority: 1,
            base: base.to_string(),
            protocol: ResolverProtocol::FormToken,
            interval_ms,
        };
        let sites = vec![make("a.example", 60000), make("b.example", 0)];
        let health = ResolverHealth::default();
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
        health.mark_resolved("a.example");
        // A 处于 60s 冷却，B 无冷却 → 直接跳过 A 选 B，返回等待 0。
        let (site, cooldown) = health.pick(&sites).unwrap();
        assert_eq!(site.base, "b.example");
        assert!(cooldown.is_zero());
    }

    // 全站冷却兜底：所有站都在冷却时返回等待最短的站 + 剩余冷却，不返回 0 等待。
    #[test]
    fn health_pick_falls_back_when_all_sites_cooling() {
        use super::ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |base: &str, interval_ms: u64| ResolverSite {
            priority: 1,
            base: base.to_string(),
            protocol: ResolverProtocol::FormToken,
            interval_ms,
        };
        let sites = vec![make("a.example", 120), make("b.example", 20)];
        let health = ResolverHealth::default();
        health.mark_resolved("a.example");
        health.mark_resolved("b.example");
        let (site, cooldown) = health.pick(&sites).unwrap();
        // b 的 20ms 冷却更短，先恢复；等待时间不应超过其 interval。
        assert_eq!(site.base, "b.example");
        assert!(cooldown > Duration::ZERO && cooldown <= Duration::from_millis(20));
    }

    // 全组惩罚兜底：保持原行为——仍返回最高优先级站点，保证至少尝试一次。
    #[test]
    fn health_pick_falls_back_when_whole_group_penalized() {
        use super::ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let sites = vec![
            ResolverSite { priority: 2, base: "high.example".to_string(), protocol: ResolverProtocol::JsonSameHost, interval_ms: 0 },
            ResolverSite { priority: 1, base: "low.example".to_string(), protocol: ResolverProtocol::FormToken, interval_ms: 0 },
        ];
        let health = ResolverHealth::default();
        health.penalize("high.example", Duration::from_secs(300));
        health.penalize("low.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "high.example");
    }

    // 优先级组切换：高优先级被惩罚时转低优先级组，低组内按顺序轮转。
    #[test]
    fn health_pick_switches_priority_groups_and_recovers() {
        use super::ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |priority: u8, base: &str| ResolverSite {
            priority,
            base: base.to_string(),
            protocol: if priority == 2 { ResolverProtocol::JsonSameHost } else { ResolverProtocol::FormToken },
            interval_ms: 0,
        };
        let sites = vec![
            make(2, "high.example"),
            make(1, "low-a.example"),
            make(1, "low-b.example"),
        ];
        let health = ResolverHealth::default();
        health.penalize("high.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "low-a.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "low-b.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "low-a.example");
    }

    // URL 编码：保留安全字符，编码特殊字符。
    #[test]
    fn urlencode_keeps_safe_encodes_special() {
        assert_eq!(urlencode("https://t.me/a/1?x=1&y=2"), "https%3A%2F%2Ft.me%2Fa%2F1%3Fx%3D1%26y%3D2");
    }

    // 过期时间提取：直链 query 里的秒级/毫秒级时间戳都能解析。
    #[test]
    fn extract_expire_at_reads_url_timestamp() {
        let now = now_unix_secs();
        let secs = now + 7200;
        assert_eq!(
            extract_expire_at(&format!("http://dl/file?expires={}", secs), None),
            Some(secs)
        );
        // 13 位毫秒时间戳应除以 1000，不能当成秒（否则过期时间会大到离谱）。
        assert_eq!(
            extract_expire_at(&format!("http://dl/file?ts={}000", secs), None),
            Some(secs)
        );
    }

    // 过期时间提取：站点响应 expires_in（相对秒数）也能用。
    #[test]
    fn extract_expire_at_reads_expires_in() {
        let now = now_unix_secs();
        let got = extract_expire_at("http://dl/file", Some(r#"{"expires_in":3600}"#));
        assert!(got.is_some());
        let delta = got.unwrap() - now;
        assert!(delta >= 3599 && delta <= 3601, "expires_in 应转成约当前时间+3600 秒");
    }

    // 直链与响应都没有过期信息时返回 None，由调用方用兜底 TTL。
    #[test]
    fn extract_expire_at_returns_none_without_hints() {
        assert_eq!(extract_expire_at("http://dl/file", None), None);
        assert_eq!(extract_expire_at("http://dl/file?expires=abc", Some("{}")), None);
    }

    // 日志主机提取：去掉 scheme、端口、用户信息，避免把签名 URL 写进统计日志。
    #[test]
    fn url_host_extraction_strips_credentials_and_port() {
        assert_eq!(
            super::extract_url_host("https://u:p@cdn-host:8443/file?token=abc"),
            "cdn-host"
        );
        assert_eq!(super::extract_url_host("http://host-a/b"), "host-a");
    }

    // 速度计算：按 MiB/s；0 毫秒不除零。
    #[test]
    fn transfer_speed_mbps_handles_zero_duration() {
        assert_eq!(super::transfer_speed_mbps(1024 * 1024, 1000), 1.0);
        assert_eq!(super::transfer_speed_mbps(999, 0), 0.0);
    }

    // 排队 JSON 检测：queued=true / code=queued 都识别，poll 路径能取出。
    #[test]
    fn sniff_download_json_detects_queued_response() {
        let root = std::env::temp_dir().join(format!("ldtf-json-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("response.part");
        std::fs::write(
            &path,
            br#"{"queued":true,"position":10,"poll":"/api/download-status?url=x","code":"queued"}"#,
        )
        .unwrap();
        assert_eq!(
            super::sniff_download_json(&path),
            super::DownloadJsonKind::Queued {
                poll_path: "/api/download-status?url=x".to_string()
            }
        );
        std::fs::write(&path, br#"{"error":"server_busy"}"#).unwrap();
        assert_eq!(super::sniff_download_json(&path), super::DownloadJsonKind::OtherJson);
        std::fs::write(&path, b"PK\x03\x04binary-zip-content").unwrap();
        assert_eq!(super::sniff_download_json(&path), super::DownloadJsonKind::Binary);
        std::fs::remove_dir_all(root).unwrap();
    }

    // poll 相对路径拼 base；绝对 URL 原样保留。
    #[test]
    fn resolve_poll_url_joins_relative_and_keeps_absolute() {
        assert_eq!(
            super::resolve_poll_url("https://dl.example", "/api/download-status?url=x"),
            "https://dl.example/api/download-status?url=x"
        );
        assert_eq!(
            super::resolve_poll_url("https://dl.example", "api/status"),
            "https://dl.example/api/status"
        );
        assert_eq!(
            super::resolve_poll_url("https://dl.example", "https://cdn.example/real"),
            "https://cdn.example/real"
        );
    }

    // ready 判定：只有 ready=true 才算就绪（响应不含直链，真实文件用原 download URL 重取）。
    #[test]
    fn size_split_routes_large_around_bot_api() {
        assert!(!super::skip_bot_api_for(None));
        assert!(!super::skip_bot_api_for(Some(1024)));
        assert!(!super::skip_bot_api_for(Some(20 * 1024 * 1024)));
        assert!(super::skip_bot_api_for(Some(20 * 1024 * 1024 + 1)));
    }

    #[test]
    fn parsed_ready_detects_ready_state() {
        assert!(super::parsed_ready(r#"{"ready":true,"state":"idle","reason":"ok"}"#));
        assert!(super::parsed_ready(r#"{"ready":true}"#));
        assert!(!super::parsed_ready(r#"{"ready":false,"state":"blocked"}"#));
        assert!(!super::parsed_ready("not json"));
        assert_eq!(
            super::resolve_poll_url("https://dl.example", "https://cdn.example/c"),
            "https://cdn.example/c"
        );
    }

    // 从错误文本取 poll 路径（与 finish_download 的错误格式配套）。
    #[test]
    fn poll_path_from_error_extracts_marker() {
        assert_eq!(
            super::poll_path_from_error("下载响应为排队 JSON，poll=/api/download-status?url=x"),
            Some("/api/download-status?url=x".to_string())
        );
        assert_eq!(super::poll_path_from_error("curl 下载失败: xxx"), None);
    }

    // 防误判端到端：JSON 伪文件绝不提交为最终文件，.part 被清理并带 poll 信息。
    #[test]
    fn finish_download_rejects_json_and_keeps_binary() {
        let root = std::env::temp_dir().join(format!("ldtf-finish-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let save_path = root.join("movie.zip");
        let part_path = super::part_path_for(&save_path);

        std::fs::write(
            &part_path,
            br#"{"queued":true,"poll":"/api/status?id=1","code":"queued"}"#,
        )
        .unwrap();
        let error = super::finish_download(&part_path, &save_path, None).unwrap_err();
        assert!(
            error.to_string().contains("poll=/api/status?id=1"),
            "排队错误应带 poll 路径"
        );
        assert!(!save_path.exists(), "JSON 响应绝不能提交为下载文件");
        assert!(!part_path.exists(), "伪 JSON .part 应清理，避免被当作续传断点");

        // 正常二进制仍按原逻辑提交。
        let binary = b"PK\x03\x04real-zip-content";
        std::fs::write(&part_path, binary).unwrap();
        assert_eq!(super::finish_download(&part_path, &save_path, None).unwrap(), binary.len());
        assert_eq!(std::fs::read(&save_path).unwrap(), binary);
        std::fs::remove_dir_all(root).unwrap();
    }

    // size 提取字段真实性：org 顶层 size/file_size，net data.data.file_size/size。
    #[test]
    fn extract_expected_size_reads_real_response_fields() {
        // org file-info 顶层 size。
        assert_eq!(
            super::extract_expected_size(r#"{"token":"abc","size":165000000}"#),
            Some(165_000_000)
        );
        assert_eq!(
            super::extract_expected_size(r#"{"token":"abc","file_size":2048}"#),
            Some(2048)
        );
        // net proxy.php 嵌套 data.data。
        assert_eq!(
            super::extract_expected_size(r#"{"success":true,"data":{"data":{"link":"https://x","file_size":4096}}}"#),
            Some(4096)
        );
        assert_eq!(
            super::extract_expected_size(r#"{"success":true,"data":{"data":{"size":8192}}}"#),
            Some(8192)
        );
        // 拿不到 size 时 None：字符串、负数、0、缺失字段都不当作有效大小。
        assert_eq!(super::extract_expected_size(r#"{"token":"x","size":"165000000"}"#), None);
        assert_eq!(super::extract_expected_size(r#"{"token":"x","size":-1}"#), None);
        assert_eq!(super::extract_expected_size(r#"{"token":"x","size":0}"#), None);
        assert_eq!(super::extract_expected_size(r#"{"token":"x"}"#), None);
        assert_eq!(super::extract_expected_size("not json"), None);
    }

    // 提交前大小校验：匹配通过、不符失败且删 .part、None 跳过校验。
    #[test]
    fn finish_download_size_check_matching_mismatch_and_none() {
        let root = std::env::temp_dir().join(format!("ldtf-size-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        // 匹配：正常提交。
        let exact = root.join("exact.bin");
        let part_exact = super::part_path_for(&exact);
        let payload = b"exact-payload";
        std::fs::write(&part_exact, payload).unwrap();
        assert_eq!(
            super::finish_download(&part_exact, &exact, Some(payload.len() as u64)).unwrap(),
            payload.len()
        );
        assert_eq!(std::fs::read(&exact).unwrap(), payload);

        // 不符：判失败、不 rename、删 .part（错误文本含 expected/actual）。
        let partial = root.join("partial.bin");
        let part_partial = super::part_path_for(&partial);
        std::fs::write(&part_partial, b"short").unwrap();
        let error = super::finish_download(&part_partial, &partial, Some(999))
            .unwrap_err()
            .to_string();
        assert!(error.contains("文件大小不符 expected=999 actual=5"), "{}", error);
        assert!(!partial.exists(), "大小不符绝不提交为最终文件");
        assert!(!part_partial.exists(), "大小不符删 .part，避免续出损坏文件");

        // None：跳过校验，兼容没给 size 的站点。
        let unknown = root.join("unknown.bin");
        let part_unknown = super::part_path_for(&unknown);
        std::fs::write(&part_unknown, b"any-size").unwrap();
        assert_eq!(
            super::finish_download(&part_unknown, &unknown, None).unwrap(),
            b"any-size".len()
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // 换站续传边界：size 不同/已满清 .part；size 一致未满或 size 未知可续传。
    #[test]
    fn should_restart_part_boundaries() {
        // 换站 size 不同 → 从头。
        assert!(super::should_restart_part(1000, Some(5000), Some(9000)));
        // 旧 .part 已到/超过新 size → 从头（无论旧站 size 是否一致）。
        assert!(super::should_restart_part(5000, Some(5000), Some(5000)));
        assert!(super::should_restart_part(6000, Some(5000), Some(5000)));
        // size 一致且未满 → 允许 -C - 续传。
        assert!(!super::should_restart_part(1000, Some(5000), Some(5000)));
        // 新站无 size → 沿用原续传行为；旧站无 size 但 part 未满 → 允许续传。
        assert!(!super::should_restart_part(1000, None, Some(5000)));
        assert!(!super::should_restart_part(1000, Some(5000), None));
    }

    // 缓存命中路径闭环：缓存里存的 size 被读出后传给 finish_download 校验。
    // 需求：缓存命中是大头路径，size 必须真正贯通到提交校验，不能写死 None。
    #[test]
    fn cached_size_is_used_for_download_validation() {
        let root = std::env::temp_dir().join(format!("ldtf-cache-size-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let coordinator = crate::dedup::DownloadCoordinator::new(&root);
        let future = super::now_unix_secs() + 3600;
        coordinator.save_link("UID", "http://cached/file".to_string(), future, Some(5000));

        // 模拟缓存命中：从缓存取回 size（与 download() 中 cached.size 同源），传给提交校验。
        let cached = coordinator.get_cached_link("UID").expect("缓存应命中");
        let save_path = root.join("cached.bin");
        let part_path = super::part_path_for(&save_path);
        std::fs::write(&part_path, b"partial-only").unwrap();
        let error = super::finish_download(&part_path, &save_path, cached.size)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("文件大小不符 expected=5000 actual=12"),
            "缓存 size 必须触发校验: {}",
            error
        );
        assert!(!save_path.exists(), "校验失败不得提交最终文件");
        assert!(!part_path.exists(), "校验失败应删 .part");

        // size 一致时正常提交。
        let payload = vec![0u8; 5000];
        std::fs::write(&part_path, &payload).unwrap();
        assert_eq!(
            super::finish_download(&part_path, &save_path, cached.size).unwrap(),
            5000
        );
        assert_eq!(std::fs::read(&save_path).unwrap(), payload);
        std::fs::remove_dir_all(root).unwrap();
    }

    // 传输错误分类：只有 curl18/56 能从断点续传，22(含 5xx) 必须立即换站。
    #[test]
    fn resumable_errors_only_include_transfer_interruptions() {
        assert!(is_resumable_transfer_error("curl: (18) transfer closed"));
        assert!(is_resumable_transfer_error("curl: (56) Recv failure"));
        assert!(!is_resumable_transfer_error("curl: (22) The requested URL returned error: 503"));
        assert!(!is_resumable_transfer_error("curl: (22) The requested URL returned error: 429"));
        assert_eq!(curl_error_codes("curl: (18) x curl: (56) y"), vec![18, 56]);
    }

    // .part 存在且非空时就带 -C -：resume 状态字段不影响续传决策。
    #[test]
    fn curl_command_uses_range_whenever_part_exists() {
        let root = std::env::temp_dir().join(format!("ldtf-curl-args-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let save_path = root.join("archive.zip");
        let part_path = part_path_for(&save_path);
        std::fs::write(&part_path, b"existing bytes").unwrap();

        let program = build_curl_command("", "http://example/file", &part_path, true);
        let arguments: Vec<String> = program
            .get_args()
            .map(|argument| argument.to_string_lossy().to_string())
            .collect();
        assert_eq!(
            arguments.windows(2).find(|pair| pair[0] == "-C" && pair[1] == "-"),
            Some(vec!["-C".to_string(), "-".to_string()].as_slice()),
            "有 .part 时应带 -C -"
        );
        assert!(!arguments.iter().any(|argument| argument == "--retry"), "不应使用裸 --retry");
        std::fs::remove_dir_all(root).unwrap();
    }

    // 无 .part 时绝不发 Range：全新文件必须从 0 开始，避免 curl 对空文件 -C - 报错。
    #[test]
    fn curl_command_omits_range_for_fresh_download() {
        let root = std::env::temp_dir().join(format!("ldtf-curl-fresh-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let part_path = part_path_for(&root.join("fresh.bin"));
        assert_eq!(part_file_size(&part_path), None, "全新文件不应有 .part 大小");

        let program = build_curl_command("", "http://example/file", &part_path, false);
        let arguments: Vec<String> = program
            .get_args()
            .map(|argument| argument.to_string_lossy().to_string())
            .collect();
        assert!(
            !arguments.windows(2).any(|pair| pair[0] == "-C"),
            "全新下载不应带 -C"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // Range 不支持的判定条件：curl(33) 且有 .part 时才清空重下，避免误清有效断点。
    #[test]
    fn range_fallback_only_on_unsupported_range() {
        let root = std::env::temp_dir().join(format!("ldtf-fallback-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let part_path = part_path_for(&root.join("fallback.bin"));
        std::fs::write(&part_path, b"stale-part").unwrap();

        let unsupported = "curl: (33) HTTP server does not seem to support byte ranges";
        let interrupted = "curl: (18) transfer closed";
        assert!(
            part_file_size(&part_path).unwrap_or(0) > 0
                && curl_error_codes(unsupported).contains(&33),
            "有 .part 且 curl(33) 时应清空重下"
        );
        assert!(
            !(curl_error_codes(interrupted).contains(&33)),
            "断流错误不应误判为 Range 不支持"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // 直链下载实测（需环境变量提供直链与代理）：
    //   TEST_DIRECT_URL=<直链> TEST_PROXY_URL=<代理> cargo test -- --ignored
    // 默认忽略：直链有时效、依赖外部站，不进常规测试；用于手动验证解析通道最后一环。
    #[test]
    #[ignore]
    fn curl_download_real_url_when_provided() {
        let url = match std::env::var("TEST_DIRECT_URL") {
            Ok(value) if !value.is_empty() => value,
            _ => return,
        };
        let proxy = std::env::var("TEST_PROXY_URL").unwrap_or_default();
        let out = std::env::temp_dir().join(format!("tg-dl-curl-test-{}", std::process::id()));
        let written = super::curl_download(&proxy, &url, &out, None).expect("直链下载应成功");
        assert!(written > 0, "应下载到非零字节");
        assert_eq!(std::fs::metadata(&out).unwrap().len(), written as u64, "落盘大小应与返回一致");
        let _ = std::fs::remove_file(&out);
    }

}
