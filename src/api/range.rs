use serde_json::Value;
use anyhow::{anyhow, Context, Result};



pub(crate) fn split_base(base: &str) -> (&str, &str) {
    match base.find("/bot") {
        Some(index) => (&base[..index], &base[index + 4..]),
        None => (base, ""),
    }
}

// 由 getFile 返回的 file_path 构造文件下载 URL（纯函数，便于测试）。
// 兼容三种形态：绝对 URL 直接用；v1/<id>:<hash>/... 完整路径拼到服务根域名；
// 其余相对路径按官方形态拼 <root>/file/bot<token>/<path>。
pub(crate) fn build_file_url(api_root: &str, token: &str, file_path: &str) -> String {
    let file_path = file_path.trim_start_matches('/');
    if file_path.starts_with("http://") || file_path.starts_with("https://") {
        return file_path.to_string();
    }
    if file_path.starts_with("v1/") {
        let host = api_root.split("/v1/").next().unwrap_or(api_root);
        return format!("{}/{}", host.trim_end_matches('/'), file_path);
    }
    format!("{}/file/bot{}/{}", api_root.trim_end_matches('/'), token, file_path)
}

// 下载单个文件：先 getFile 换 file_path，再从 file 端点取二进制落盘。
// 需求：Bot API 下载分两步；本地 Bot API Server 场景下 file 端点指向本地服务，可支持大文件。
// 思路：云端地址是 <root>/file/bot<token>/<file_path>，本地服务结构一致，仅 root 不同。
// .part 完成标记：流正常 EOF + flush + sync_all 后写入，内容是完成时的字节数。
// 需求：仅凭 .part 长度 == expected 就跳过网络直接提交不安全——半截坏字节可能恰好等长。
//       只有带标记且标记值 == 实际长度 == expected 才允许"免网络提交"。

pub(crate) const PART_DONE_SUFFIX: &str = ".done";
// 无完成标记但等长时，小文件直接删 .part 重下（成本可忽略）；大文件才发尾部 Range 比对。
pub(crate) const PART_VERIFY_SMALL_FILE_BYTES: u64 = 1024 * 1024;
// 大文件尾部比对的字节数。
pub(crate) const PART_TAIL_VERIFY_BYTES: u64 = 64 * 1024;

pub(crate) fn part_done_path(part_path: &std::path::Path) -> std::path::PathBuf {
    let mut name = part_path.as_os_str().to_os_string();
    name.push(PART_DONE_SUFFIX);
    std::path::PathBuf::from(name)
}

// 读取完成标记值；不存在/损坏返回 None。
pub(crate) fn read_part_done(part_path: &std::path::Path) -> Option<u64> {
    std::fs::read_to_string(part_done_path(part_path))
        .ok()?
        .trim()
        .parse()
        .ok()
}

// 判定"是否可以免网络直接提交"：需同时满足 标记存在、标记值==expected、part 实际长度==expected。
pub(crate) fn can_commit_without_network(part_path: &std::path::Path, expected: u64) -> bool {
    let marker = match read_part_done(part_path) {
        Some(value) => value,
        None => return false,
    };
    if marker != expected {
        return false;
    }
    crate::large_file::part_file_size(part_path) == Some(expected)
}


#[derive(Debug, Clone)]

pub(crate) struct FileMeta {
    pub(crate) file_path: String,
    pub(crate) file_size: Option<u64>,
}

// 解析 getFile 响应（纯函数，便于测试）。ok=false 或缺 file_path 返回 Err。
pub(crate) fn parse_get_file_response(text: &str) -> Result<FileMeta> {
    let parsed: Value = serde_json::from_str(text).context("getFile 响应不是合法 JSON")?;
    if parsed.get("ok") != Some(&Value::Bool(true)) {
        return Err(anyhow!("getFile 返回错误: {}", text));
    }
    let result = parsed.get("result").context("getFile 响应缺少 result")?;
    let file_path = result
        .get("file_path")
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
        .context("getFile 响应缺少 file_path")?
        .to_string();
    let file_size = result
        .get("file_size")
        .and_then(Value::as_u64)
        .filter(|v| *v > 0);
    Ok(FileMeta { file_path, file_size })
}

// 解析 Content-Range 头为 (起始, 结束, 总大小)，如 "bytes 100-499/500"。
// 解析 Content-Range。兼容非标准写法：
//  - 标准 206: "bytes 100-499/500"
//  - 标准 416: "bytes */500"（range 为 "*"，起点未知）
//  - 第三方网关实测: "bytes 1000000-*/*"（end 与 total 均为 "*"，只给出起点）
// end/total 为 "*" 时返回 0（调用方把 total==0 当作"未知，跳过总大小比对"）。
pub(crate) fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let value = value.trim();
    let body = value.strip_prefix("bytes ").or_else(|| value.strip_prefix("bytes="))?;
    let (range, total) = body.split_once('/')?;
    let total = if total == "*" { 0 } else { total.parse().ok()? };
    if range.trim() == "*" {
        return Some((0, 0, total));
    }
    let (start, end) = range.split_once('-')?;
    let start = start.parse().ok()?;
    let end = if end == "*" { 0 } else { end.parse().ok()? };
    Some((start, end, total))
}

// 文件体 GET 的响应分类：决定是否续传/重下/提交。纯函数，便于测试。
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BodyAction {
    // 206 且起点匹配、总大小一致：追加写 .part（once 表示该响应已被消费）。
    ResumeAppend { total: u64 },
    // 200：服务端忽略 Range，从头覆盖写。
    OverwriteFromZero,
    // 已完整（.part 已等于 expected_size，或 416 且 resume_from==total）：直接提交。
    CommitComplete,
    // 不一致（起点/总大小/长度不匹配）：删除 .part 从 0 重下。
    Restart { reason: String },
}

// 判定 206 响应是否可续传：Content-Range 起点必须等于 resume_from，
// 总大小与 expected_size（若已知）必须一致，否则 .part 与服务端字节流不匹配，必须重下。
pub(crate) fn classify_206(content_range: Option<&str>, resume_from: u64, expected_size: Option<u64>) -> BodyAction {
    let Some(header) = content_range else {
        return BodyAction::Restart { reason: "206 缺少 Content-Range".to_string() };
    };
    let Some((start, _end, total)) = parse_content_range(header) else {
        return BodyAction::Restart { reason: "206 Content-Range 无法解析".to_string() };
    };
    if start != resume_from {
        return BodyAction::Restart { reason: format!("206 起点 {} != resume_from {}", start, resume_from) };
    }
    if let Some(expected) = expected_size {
        if total > 0 && total != expected {
            return BodyAction::Restart { reason: format!("206 总大小 {} != expected {}", total, expected) };
        }
    }
    BodyAction::ResumeAppend { total }
}

// 判定 416 响应：Content-Range 的总大小必须同时等于 resume_from 与 expected_size
// 才算"其实已下完整"，可直接提交；否则 .part 长度与服务端不一致，必须清空重下。
pub(crate) fn classify_416(content_range: Option<&str>, resume_from: u64, expected_size: Option<u64>) -> BodyAction {
    let total = content_range
        .and_then(parse_content_range)
        .map(|(_, _, total)| total)
        .unwrap_or(0);
    if total > 0 && resume_from > 0 && Some(total) == expected_size && resume_from == total {
        BodyAction::CommitComplete
    } else {
        BodyAction::Restart { reason: format!("416 长度不符: resume_from={} total={} expected={:?}", resume_from, total, expected_size) }
    }
}


