use anyhow::{anyhow, Context, Result as AnyResult};
use serde_json::Value;
use std::path::{Path, PathBuf};

use super::resolver::{effective_expire_at, now_unix_secs};

// 防误判读取文件头的字节数：JSON 排队/错误响应都很短，128 字节足够判定。
const JSON_SNIFF_BYTES: u64 = 128;

// 把下载响应检测为 JSON 的结果分类：普通二进制、排队响应、其它 JSON（错误/异常）。
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DownloadJsonKind {
    Binary,
    Queued { poll_path: String },
    OtherJson,
}

// 读取文件头判断是否是 JSON 响应；排队响应额外取出 poll 路径。
// 需求：org /api/download 现在 HTTP200 返回 queued JSON，绝不能当文件成功。
// 思路：只看开头非空白字符是否为 { 或 [，再用 serde_json 确认；
//       排队判定用 queued=true 或 code=queued（大小写不敏感），poll 路径兼容 poll/poll_url/url。
pub(super) fn sniff_download_json(part_path: &Path) -> DownloadJsonKind {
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

// 换站时是否必须丢弃旧 .part 从头下载，而不是用 -C - 续传。
// 需求：换站后字节流可能不同（同一文件不同站编码/切分不一致），
//       旧 .part 与新的 expected_size 不一致时必须从头，不能拼出一个损坏文件。
// 思路：新 size 已知、旧 .part 已 >= 新 size（说明是其它版本/已下完）→ 从头；
//       前后两站都记录了 size 且不一致 → 从头；否则（size 一致、part 未满，或任一侧未知）→ 允许续传。
pub(super) fn should_restart_part(part_size: u64, new_expected: Option<u64>, last_expected: Option<u64>) -> bool {
    let Some(new_size) = new_expected else {
        return false; // 新站没给 size，沿用现有续传行为
    };
    if part_size >= new_size {
        return true; // .part 已满或超出，绝不能续传
    }
    matches!((last_expected, new_expected), (Some(old), Some(new)) if old != new)
}

// 大小分流判定：已知超过配置的 Bot API 上限（MB）→ 跳过 Bot API 直接走解析站；
// 小文件或大小未知 → 先走 Bot API（不占解析队列）。上限由配置传入，官方云默认 20MB。
pub(super) fn skip_bot_api_for(known_size: Option<u64>, limit_mb: u64) -> bool {
    let limit_bytes = limit_mb.saturating_mul(1024 * 1024);
    known_size.map(|n| n > limit_bytes).unwrap_or(false)
}

// 从 .part 大小判断断点；读不到元数据时按无断点处理，不能误判成可续传。
pub(crate) fn part_file_size(part_path: &Path) -> Option<u64> {
    std::fs::metadata(part_path).ok().map(|meta| meta.len())
}

// 直链旁路目录：下载根目录下的 url/ 子目录，集中存放便于查找。
fn url_dir(download_dir: &Path) -> PathBuf {
    download_dir.join("url")
}

// 直链旁路文件：url/<file_unique_id>.url（稳定、不撞名，不同来源同名文件也独立）。
pub(super) fn direct_url_path(download_dir: &Path, unique_id: &str) -> PathBuf {
    url_dir(download_dir).join(format!("{}.url", unique_id))
}

// 清理过期直链文件：读每个 .url 的 URL，用与 state.json 保存直链相同的 effective_expire_at
// 判定过期（URL 自身时间戳优先；取不到则按文件 mtime + 默认 TTL）。已过期的删除。
// 需求：直链有寿命（通常2h），过期链接留着没用还会误导手动续传，写新直链时顺带清理。
fn cleanup_expired_urls(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    let now = now_unix_secs();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("url") {
            continue;
        }
        let Ok(content) = std::fs::read_to_string(&path) else { continue };
        let url = content.trim();
        // 取不到 URL 时间戳时，以文件写入时刻（mtime）为基准加默认 TTL；
        // 这与 state.json 保存直链时的 fallback 一致，避免两处判定不同步。
        let mtime = std::fs::metadata(&path)
            .ok()
            .and_then(|meta| meta.modified().ok())
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(now);
        let expire_at = effective_expire_at(url, None, mtime);
        if expire_at <= now {
            if let Err(err) = std::fs::remove_file(&path) {
                tracing::warn!(?path, error = %err, "删除过期直链文件失败");
            } else {
                tracing::debug!(?path, "已清理过期直链文件");
            }
        }
    }
}

pub(super) fn write_direct_url_file(download_dir: &Path, unique_id: &str, direct_url: &str) {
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

pub(crate) fn part_path_for(save_path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.part", save_path.to_string_lossy()))
}

// 校验并提交下载结果：0 字节视为失败，.part 保留供下次续传；成功才 rename。
pub(crate) fn finish_download(part_path: &Path, save_path: &Path, expected_size: Option<u64>) -> AnyResult<usize> {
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

// 独立测试可调用的 .part 大小查询（与状态表快照字节数口径一致）。
pub(crate) fn part_file_size_for_path(save_path: &Path) -> Option<u64> {
    part_file_size(&part_path_for(save_path))
}
