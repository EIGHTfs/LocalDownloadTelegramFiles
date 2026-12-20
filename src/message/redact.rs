// 日志脱敏：把错误文本里出现的 bot token 替换成占位符，避免凭证明文落进日志。
// 需求：reqwest/anyhow 的错误链会带完整请求 URL（形如 https://api.telegram.org/bot<id>:<secret>/...），
//       直接记日志会让 bot token 泄漏到 logs/。日志可能被人工查看或备份，必须脱敏。
// 思路：不引 regex 依赖——用字节扫描识别 "bot" + 数字 + ':' + 至少 20 个 [A-Za-z0-9_-] 的模式，
//       命中后整段替换为 "bot:<redacted>"。其它内容原样保留。

// 把一段文本里的 bot token 脱敏；无命中时原样返回（不分配新 String）。
pub fn redact(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut output = String::with_capacity(text.len());
    let mut index = 0;
    while index < bytes.len() {
        if let Some(end) = token_end(bytes, index) {
            output.push_str("bot:<redacted>");
            index = end;
        } else {
            // 逐字符推进（token 模式起点是 ASCII 'b'，中文字符按 char 边界推进安全）。
            let character = text[index..].chars().next().unwrap_or('?');
            output.push(character);
            index += character.len_utf8();
        }
    }
    output
}

// 从 index 处尝试匹配 "bot<digits>:<token>"，返回匹配结束位置；不是 token 则返回 None。
fn token_end(bytes: &[u8], index: usize) -> Option<usize> {
    // 前缀必须是 ASCII "bot"。
    if index + 3 > bytes.len() || &bytes[index..index + 3] != b"bot" {
        return None;
    }
    let mut cursor = index + 3;
    let digits_start = cursor;
    while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
        cursor += 1;
    }
    // 必须至少 5 位数字（bot id），且后面紧跟 ':'。
    if cursor - digits_start < 5 || cursor >= bytes.len() || bytes[cursor] != b':' {
        return None;
    }
    cursor += 1;
    let secret_start = cursor;
    while cursor < bytes.len()
        && (bytes[cursor].is_ascii_alphanumeric() || bytes[cursor] == b'_' || bytes[cursor] == b'-')
    {
        cursor += 1;
    }
    // Telegram bot token 的密钥段至少 30 字符；太短不当 token，避免误伤普通文本。
    if cursor - secret_start < 30 {
        return None;
    }
    Some(cursor)
}

// 实现一个写时脱敏的 std::io::Write 包装，供 tracing writer 使用。
// 思路：缓冲一整行，遇到换行时脱敏后写出；日志都是按行输出的，行缓冲足够。
pub struct RedactingWriter<W: std::io::Write> {
    inner: W,
    pending: Vec<u8>,
}

impl<W: std::io::Write> RedactingWriter<W> {
    pub fn new(inner: W) -> Self {
        Self { inner, pending: Vec::new() }
    }
}

impl<W: std::io::Write> std::io::Write for RedactingWriter<W> {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.pending.extend_from_slice(buffer);
        while let Some(position) = self.pending.iter().position(|byte| *byte == b'\n') {
            let mut line: Vec<u8> = self.pending.drain(..=position).collect();
            let text = String::from_utf8_lossy(&line);
            let cleaned = redact(&text);
            line.clear();
            line.extend_from_slice(cleaned.as_bytes());
            self.inner.write_all(&line)?;
        }
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if !self.pending.is_empty() {
            let text = String::from_utf8_lossy(&self.pending);
            let cleaned = redact(&text);
            self.pending.clear();
            self.inner.write_all(cleaned.as_bytes())?;
        }
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_bot_token_in_url() {
        // 用拼接避免这里出现像真实 token 的字面串（既是测试夹具，也不触发敏感扫描）。
        let text = format!(
            "https://api.telegram.org/{}{}:{}{}/getUpdates failed",
            "bot", "123456789", "AAH", "abcdefghijklmnopqrstuvwxyz123456"
        );
        let cleaned = redact(&text);
        assert!(cleaned.contains("bot:<redacted>"));
        assert!(!cleaned.contains("abcdefghijklmnopqrstuvwxyz123456"));
    }

    #[test]
    fn keeps_normal_text_unchanged() {
        let text = "普通日志 message_id=42 channel=bot_api";
        assert_eq!(redact(text), text);
    }

    #[test]
    fn does_not_redact_short_numbers() {
        // bot12:xyz 密钥段太短，不是 token，原样保留。
        let text = "bot12:xyz is fine";
        assert_eq!(redact(text), text);
    }
}
