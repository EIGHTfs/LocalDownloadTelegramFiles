use crate::config::{ResolverProtocol, ResolverSite};
use crate::error_policy;
use anyhow::{anyhow, Context, Result as AnyResult};
use serde_json::Value;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::health::ResolverHealth;

// 解析串行锁：全局同时只允许 1 个解析请求，避免一次性转发几十个文件时同时打解析站导致限流。
// 需求：大文件不要一次性全去解析，按顺序；Semaphore(1) 让解析排队。
// 思路：tokio::sync::Semaphore const_new(1) + OnceLock 惰性全局实例，调用处 acquire().await。
static RESOLVE_SEMAPHORE: OnceLock<tokio::sync::Semaphore> = OnceLock::new();

pub(super) fn resolve_semaphore() -> &'static tokio::sync::Semaphore {
    RESOLVE_SEMAPHORE.get_or_init(|| tokio::sync::Semaphore::const_new(1))
}

// 解析站请求必须带的浏览器头。
// 需求：解析站校验 Referer/Origin/X-Requested-With/UA，缺一返回 403。
const RESOLVER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

// 解析站限制由配置侧维护（配额/冷却/直链有效期各不相同）。
// 根据错误工厂的动作执行降权；NoPenalty（确定性失败）不降权站点。
// 需求：错误分类与处理集中在 error_policy，调用方只执行动作。
pub(super) fn apply_action(health: &ResolverHealth, base: &str, action: error_policy::Action) {
    match action {
        error_policy::Action::Penalize { duration, .. } => health.penalize(base, duration),
        error_policy::Action::NoPenalty => {}
    }
}

// 直链缓存兜底有效期：站点未给出 expires_in、直链里也没有秒级时间戳时使用。
// 需求：json_same_host 协议站点返回的直链有效期可能较短（例如 2 小时级别），
//       取 2h 既能减少解析又不至于用到过期链接。
pub(super) const DEFAULT_LINK_TTL_SECS: i64 = 2 * 60 * 60;

// 排队轮询上限：总超时 15 分钟、间隔 6 秒；防止站点一直 blocked 时无限等待。
// 需求：线上 queued 响应可能长时间 blocked（server_busy），必须有上限后换站。
const QUEUE_POLL_TOTAL_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const QUEUE_POLL_INTERVAL: Duration = Duration::from_secs(6);

// 相对 poll 路径拼到站点 base；绝对 URL 原样返回。
pub(super) fn resolve_poll_url(base: &str, poll_path: &str) -> String {
    if poll_path.starts_with("http://") || poll_path.starts_with("https://") {
        return poll_path.to_string();
    }
    format!("{}/{}", base.trim_end_matches('/'), poll_path.trim_start_matches('/'))
}

// 从防误判错误文本里取 poll 路径：错误由 finish_download 生成，格式固定。
pub(super) fn poll_path_from_error(error_text: &str) -> Option<String> {
    let marker = "排队 JSON，poll=";
    let rest = error_text.split_once(marker)?.1;
    let path = rest.trim();
    if path.is_empty() { None } else { Some(path.to_string()) }
}

// 从 ready 响应取真实直链：兼容常见字段，取不到返回 None（上层记完整响应日志）。
// 判断排队轮询响应是否就绪。
// 需求：站点 ready 响应形如 {"ready":true,"state":"idle","reason":"ok"}，不含直链字段；
//       真实文件由原 download URL 重新请求获得，故只需判断 ready 布尔值。
pub(super) fn parsed_ready(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|parsed| parsed.get("ready").and_then(Value::as_bool))
        .unwrap_or(false)
}

// 拼大文件手动下载链接。纯函数便于单测；username 去掉可能的 @ 前缀与首尾空白。
// 需求：Bot API 下不了大文件，需给出 t.me 公开消息链接供外部下载器使用。
// 思路：只做字符串拼接，不碰网络与配置；message_id 来自触发下载的那条消息。
pub(super) fn manual_link(public_username: &str, message_id: i64) -> String {
    format!(
        "https://t.me/{}/{}",
        public_username.trim().trim_start_matches('@'),
        message_id
    )
}

// 从 json_same_host 协议站点响应取直链：POST /api/file-info 返回 file-info，
// GET /api/download?url=&token= 是直链，拼好后返回。
// 需求：该协议两步：先拿签名 token，再拼 download 端点；返回完整可下载 URL。
pub(super) fn direct_from_json_same_host(body: &str, telegram_link: &str) -> Option<String> {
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
pub(super) fn direct_from_form_token(body: &str) -> Option<String> {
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
pub(super) fn extract_expected_size(body: &str) -> Option<u64> {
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

// 统一解析入口：按配置里的 protocol 分派到具体协议实现，把 t.me 链接换成直链。
// 需求：不同解析站协议不同（REST/JSON 或 token+表单），对调用方透明；代码不读站点地址特征。
// 思路：protocol 由配置文件显式给出；失败返回 Err，由调用方对站点降权并换站。
pub(super) async fn resolve_via_site(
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
pub(super) fn urlencode(text: &str) -> String {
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
pub(super) fn extract_expire_at(direct_url: &str, resolve_body: Option<&str>) -> Option<i64> {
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
    // 直链把过期时间嵌在路径里（如 dl.telegramdownloader.net/dl/<id>.<unix秒>.<hash>），
    // 没有 query 参数可读；取路径里的 10 位时间戳段（前后是 '.'）作为过期时刻。
    let path_part = direct_url.split_once('?').map(|(p, _)| p).unwrap_or(direct_url);
    for segment in path_part.rsplit('/') {
        for part in segment.split('.') {
            if part.len() == 10 && part.chars().all(|c| c.is_ascii_digit()) {
                if let Ok(seconds) = part.parse::<i64>() {
                    // 只接受合理的 unix 秒范围（2001..2096），避免把普通数字 ID 误当时间戳；
                    // 已过期的时间戳也要返回（清理时据此立即删除），所以不比较 now。
                    if (1_000_000_000..4_000_000_000).contains(&seconds) {
                        return Some(seconds);
                    }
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

// 统一的有效过期时间：优先用 URL/响应里的真实时间戳；取不到时以 base_time 为基准
// 加默认 TTL（2 小时）。state.json 保存直链与 .url 清理共用这一套判定，避免两处不一致。
pub(super) fn effective_expire_at(direct_url: &str, resolve_body: Option<&str>, base_time: i64) -> i64 {
    extract_expire_at(direct_url, resolve_body).unwrap_or(base_time + DEFAULT_LINK_TTL_SECS)
}

// 当前 Unix 秒（与 dedup 的过期判断基准一致，取不到时间时回退 0）。
pub(super) fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// 轮询排队中的下载任务，直到 ready 或超时。
// 需求：org 改为异步排队，blocked/server_busy 属正常排队不能当错误降权；
//       只有超过总超时才判失败换站，避免无限等待。
// 思路：按固定间隔 GET poll 地址；ready=true 即返回 Ok——此时真实文件由原 download URL
//       重新请求获得（站点已就绪），poll 响应本身不含直链字段，不能从它取 url。
//       明确 expired/404 时立即失败。
pub(super) async fn poll_queued_download(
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
