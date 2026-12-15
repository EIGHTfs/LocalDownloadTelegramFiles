// 错误分类与处理策略：把解析/下载失败的原始文本分类，按类型分发处理动作。
// 需求：429/5xx/curl18 等站点侧错误区别对待——限流长降权、传输中断短降权、
//       未知错误轻降权；记录信息与处理动作集中，调用方只执行 Action。
// 来源：实测站点行为——org 429 按 IP 限流、org download 端点 502、
//       net 直链 curl(18) transfer closed，三者都出现过且处理方式不同。

use std::fmt;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    RateLimited,
    ServerError,
    TransferInterrupted,
    RangeUnsupported,
    InvalidLink,
    Unknown,
}

impl ErrorKind {
    pub fn label(self) -> &'static str {
        match self {
            ErrorKind::RateLimited => "rate_limited",
            ErrorKind::ServerError => "server_error",
            ErrorKind::TransferInterrupted => "transfer_interrupted",
            ErrorKind::RangeUnsupported => "range_unsupported",
            ErrorKind::InvalidLink => "invalid_link",
            ErrorKind::Unknown => "unknown",
        }
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.label())
    }
}

/// 处理动作：只表达"做什么"，不重复携带 kind（调用方已有）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Penalize { duration: Duration, retry_other_site: bool },
    NoPenalty,
}

// 时长集中定义，调参只改这里。
const RATE_LIMIT_PENALTY: Duration = Duration::from_secs(15 * 60);
const SERVER_ERROR_PENALTY: Duration = Duration::from_secs(5 * 60);
const TRANSFER_INTERRUPTED_PENALTY: Duration = Duration::from_secs(60);
const UNKNOWN_PENALTY: Duration = Duration::from_secs(2 * 60);

/// 错误文本 → 类别。纯函数，输入是 anyhow 的 Display 文本。
///
/// 复合错误（如 curl(18) 后重试又拿到 502）按严重度取最高：
/// 429 > 5xx > curl(18) > 404/确定性失败 > 未知。
pub fn classify(error_text: &str) -> ErrorKind {
    let lower = error_text.to_ascii_lowercase();
    let http = http_status_codes(&lower);
    let curl = curl_codes(&lower);

    // 429 最优先：限流可能被包在 curl(22) 里。
    if http.contains(&429) || lower.contains("too many requests") {
        return ErrorKind::RateLimited;
    }
    // 5xx：明确的站点侧故障。
    if http.iter().any(|code| (500..=599).contains(code)) || lower.contains("bad gateway") {
        return ErrorKind::ServerError;
    }
    // curl(33) 直链不支持 Range：是这条直链的特性，不是站点故障——换站重新解析可能支持，
    // 不降权站点。需在 curl(18) 之前判定（两者不会同时出现，但语义上先分清）。
    if curl.contains(&33) || lower.contains("doesn't seem to support byte ranges") || lower.contains("range unsupported") {
        return ErrorKind::RangeUnsupported;
    }
    // curl(18) 传输中断：需在 5xx 之后，但早于字节数等无关数字。
    if curl.contains(&18) || lower.contains("transfer closed") {
        return ErrorKind::TransferInterrupted;
    }
    // 确定性失败：换站没用（链接本身失效/被封/文件不存在）。
    // 需求：解析站明确说"post no longer exists / 该链接已被封禁"时是真失败，不是限流，不该降权换站。
    if http.contains(&404)
        || lower.contains("message_not_found")
        || lower.contains("no longer exists")
        || lower.contains("not found")
        || lower.contains("file is too big")
        || lower.contains("invalid file_id")
        || lower.contains("banned")
        || lower.contains("blocked")
        || lower.contains("已被封禁")
        || lower.contains("不存在")
    {
        return ErrorKind::InvalidLink;
    }
    ErrorKind::Unknown
}

/// 从文本里提取"像 HTTP 状态码"的 3 位数。
///
/// 规则（避免把字节数/耗时误当状态码）：
/// 1. 恰好 3 位、落在 100..=599；
/// 2. 后面紧跟的单位不是 bytes/kb/mb/ms 等；
/// 3. 前面 40 字符窗口里出现 http/status/error/returned/code 之一。
///
/// `lower` 必须已小写化。这里 lower 是 to_ascii_lowercase 的结果，
/// 中文字符保持原 UTF-8 边界；digit 扫描用字节但它只认 ASCII 数字，
/// 非 ASCII 字节会被跳过，不会切在字符中间（切片起点都是 ASCII 数字边界）。
fn http_status_codes(lower: &str) -> Vec<u16> {
    const CONTEXT: &[&str] = &["http", "status", "error", "returned", "code"];
    const UNITS: &[&str] = &["bytes", "byte", "remaining", "kb", "mb", "ms", "%"];

    let bytes = lower.as_bytes();
    let mut out = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if !bytes[index].is_ascii_digit() {
            index += 1;
            continue;
        }
        let start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        let digits = &lower[start..index];
        if digits.len() != 3 {
            continue;
        }
        let Ok(code) = digits.parse::<u16>() else { continue };
        if !(100..=599).contains(&code) {
            continue;
        }
        let after = lower[index..].trim_start();
        if UNITS.iter().any(|unit| after.starts_with(unit)) {
            continue; // 502 bytes / 500 ms 之类
        }
        let context_start = start.saturating_sub(40);
        let context = &lower[context_start..start];
        if CONTEXT.iter().any(|key| context.contains(key)) {
            out.push(code);
        }
    }
    out
}

/// 提取 `curl: (NN)` 的 NN。curl 错误码都是 1~2 位，不会与 HTTP 码混淆。
fn curl_codes(lower: &str) -> Vec<u16> {
    let mut out = Vec::new();
    for part in lower.split("curl: (") {
        let digits: String = part.chars().take_while(|c| c.is_ascii_digit()).collect();
        if let Ok(number) = digits.parse::<u16>() {
            out.push(number);
        }
    }
    out
}

/// 类别 → 动作。集中在一处，调用方不加判断。
pub fn decide(kind: ErrorKind) -> Action {
    match kind {
        ErrorKind::RateLimited => Action::Penalize {
            duration: RATE_LIMIT_PENALTY,
            retry_other_site: true,
        },
        ErrorKind::ServerError => Action::Penalize {
            duration: SERVER_ERROR_PENALTY,
            retry_other_site: true,
        },
        ErrorKind::TransferInterrupted => Action::Penalize {
            duration: TRANSFER_INTERRUPTED_PENALTY,
            retry_other_site: true,
        },
        // 直链不支持 Range 不该罚站：换站重新解析新直链大概率支持，站点本身没故障。
        ErrorKind::RangeUnsupported => Action::NoPenalty,
        // 链接类确定性失败：换站没用，不降权站点。
        ErrorKind::InvalidLink => Action::NoPenalty,
        // 未归类错误多来自站点瞬时异常（链接类已知问题都有明确文案归入 InvalidLink）。
        ErrorKind::Unknown => Action::Penalize {
            duration: UNKNOWN_PENALTY,
            retry_other_site: true,
        },
    }
}

/// 一步到位：错误文本 → (类别, 动作)。
#[must_use]
pub fn handle(error_text: &str) -> (ErrorKind, Action) {
    let kind = classify(error_text);
    (kind, decide(kind))
}

// ============================================================
// 单元测试
// ============================================================
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_429_and_server_errors() {
        assert_eq!(classify("curl: (22) HTTP 429 Too Many Requests"), ErrorKind::RateLimited);
        assert_eq!(classify("502 Bad Gateway"), ErrorKind::ServerError);
        assert_eq!(classify("curl: (22) The requested URL returned error: 503"), ErrorKind::ServerError);
    }

    #[test]
    fn classifies_resolver_specific_failures() {
        // 解析站明确说消息不存在/链接被封：确定性失败，不降权换站。
        assert_eq!(
            classify("That post no longer exists. It was most likely deleted, or the channel changed its username"),
            ErrorKind::InvalidLink
        );
        assert_eq!(classify("该链接已被封禁。"), ErrorKind::InvalidLink);
        assert_eq!(classify("{\"error\":\"message_not_found\"}"), ErrorKind::InvalidLink);
    }

    #[test]
    fn classifies_transfer_and_deterministic_errors() {
        assert_eq!(classify("curl: (18) transfer closed with 24944078 bytes remaining"), ErrorKind::TransferInterrupted);
        assert_eq!(classify("message_not_found: That message no longer exists"), ErrorKind::InvalidLink);
        assert_eq!(classify("file is too big"), ErrorKind::InvalidLink);
    }

    #[test]
    fn unknown_falls_back() {
        assert_eq!(classify("something weird happened"), ErrorKind::Unknown);
        assert_eq!(classify(""), ErrorKind::Unknown);
    }

    /// 真实复合错误：curl(18) 之后重试又拿到 HTTP 502，按 5xx 取最高。
    #[test]
    fn real_composite_download_failure() {
        let message = "curl 下载失败: curl: (18) transfer closed with 24944078 bytes remaining to readcurl: (22) The requested URL returned error: 502";
        assert_eq!(classify(message), ErrorKind::ServerError);
    }

    /// 回归：字节数里的 503/500 不能伪装成 HTTP 状态码。
    #[test]
    fn byte_counts_do_not_fake_http_codes() {
        assert_eq!(classify("curl: (18) transfer closed with 503 bytes remaining"), ErrorKind::TransferInterrupted);
        assert_eq!(classify("curl: (18) transfer closed with 500 MB remaining"), ErrorKind::TransferInterrupted);
        assert_eq!(classify("server busy, retry after 500 ms"), ErrorKind::Unknown);
    }

    #[test]
    fn mixed_case_and_chinese_text() {
        assert_eq!(classify("HTTP 429 Too Many Requests 请求过多"), ErrorKind::RateLimited);
        assert_eq!(classify("未知 错误"), ErrorKind::Unknown);
        assert_eq!(classify("trace_id=429abc request failed"), ErrorKind::Unknown);
    }

    #[test]
    fn factory_penalty_durations_differ() {
        let rate = decide(ErrorKind::RateLimited);
        let server = decide(ErrorKind::ServerError);
        let transfer = decide(ErrorKind::TransferInterrupted);
        let invalid = decide(ErrorKind::InvalidLink);
        fn duration(action: Action) -> Duration {
            match action {
                Action::Penalize { duration, .. } => duration,
                Action::NoPenalty => Duration::ZERO,
            }
        }
        assert!(matches!(rate, Action::Penalize { retry_other_site: true, .. }));
        assert!(duration(rate) > duration(server));
        assert!(duration(server) > duration(transfer));
        assert_eq!(invalid, Action::NoPenalty);
    }

    #[test]
    fn handle_returns_kind_and_action_consistently() {
        let (kind, action) = handle("HTTP 429");
        assert_eq!(kind, ErrorKind::RateLimited);
        assert_eq!(kind.label(), "rate_limited");
        assert!(matches!(action, Action::Penalize { .. }));
        let (kind, action) = handle("message_not_found");
        assert_eq!(kind, ErrorKind::InvalidLink);
        assert_eq!(action, Action::NoPenalty);
    }

    #[test]
    fn strips_case() {
        assert_eq!(classify("TOO MANY REQUESTS"), ErrorKind::RateLimited);
    }

    #[test]
    fn curl_33_is_range_unsupported_without_penalty() {
        let text = "curl 下载失败: curl: (33) HTTP server doesn't seem to support byte ranges. Cannot resume. [RANGE_UNSUPPORTED]";
        assert_eq!(classify(text), ErrorKind::RangeUnsupported);
        assert_eq!(decide(ErrorKind::RangeUnsupported), Action::NoPenalty);
        // 换成别的 curl 错误（18）仍是传输中断、要降权换站，不能被 33 规则误伤。
        assert_eq!(classify("curl: (18) transfer closed"), ErrorKind::TransferInterrupted);
        assert_eq!(classify("curl: (22) The requested URL returned error: 429"), ErrorKind::RateLimited);
    }
}
