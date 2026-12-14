// 日志初始化模块：控制台 + 按天滚动文件（非阻塞）+ token 脱敏，全部 JSONL 格式。
// 需求：排查问题要有完整、结构化、可落盘的日志；WorkerGuard 必须存活到程序结束，
//      否则后台写盘线程提前关闭导致日志丢失。主函数是无限循环，guard 作为局部变量自然存活。
// 脱敏：reqwest 错误链会把完整 bot token 带进日志，用 RedactingMakeWriter 包装所有 writer，
//      在写入时把 bot<id>:<secret> 替换成 bot:<redacted>；JSONL 也是一行一条，按行脱敏同样生效。

use local_download_telegram_files::redact::RedactingWriter;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

// 脱敏 MakeWriter：包装任意 MakeWriter，产出的每个 writer 都套 RedactingWriter。
// 需求：tracing 的两个 layer（console/file）都要脱敏，统一在一层做避免逐个日志点改。
struct RedactingMakeWriter<M> {
    inner: M,
}

impl<M> RedactingMakeWriter<M> {
    fn new(inner: M) -> Self {
        Self { inner }
    }
}

impl<'a, M> MakeWriter<'a> for RedactingMakeWriter<M>
where
    M: MakeWriter<'a>,
    M::Writer: std::io::Write + 'a,
{
    type Writer = RedactingWriter<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingWriter::new(self.inner.make_writer())
    }
}

// 初始化日志系统，返回 WorkerGuard（调用方必须持有到程序结束）。
pub fn init_logging() -> tracing_appender::non_blocking::WorkerGuard {
    // 日志在 Config::load() 之前初始化，这里先加载 .env 才能读到 LOG_NAME（dotenvy 幂等）。
    let _ = dotenvy::dotenv();
    let log_name = std::env::var("LOG_NAME")
        .ok()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| env!("CARGO_PKG_NAME").to_string());
    // 用 Builder 让扩展名真的是 .jsonl（daily() 会把日期追在最后，扩展名变成 .日期）；
    // filename_prefix=名称 / filename_suffix=jsonl → 生成 <名称>.<日期>.jsonl，编辑器按 *.jsonl 能识别。
    // max_log_files(14)：只留最近 14 天，避免日志无限堆积。
    let file_appender = tracing_appender::rolling::Builder::new()
        .rotation(tracing_appender::rolling::Rotation::DAILY)
        .filename_prefix(&log_name)
        .filename_suffix("jsonl")
        .max_log_files(14)
        .build("logs")
        .expect("初始化日志滚动文件失败");
    let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(filter)
        // 控制台也走 JSONL：与文件同一套结构，便于 jq 统一解析。
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(RedactingMakeWriter::new(std::io::stdout))
                .with_target(false)
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(false)
                .with_ansi(false),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(RedactingMakeWriter::new(non_blocking))
                .with_target(false)
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(false)
                .with_ansi(false),
        )
        .init();
    guard
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    // JSONL 场景的对抗性验收：把"一行 JSON 日志（含明文 bot token）"写进 RedactingWriter，
    // 断言 ① 输出里没有明文 token；② 输出仍是合法 JSON（jq 可解析）；③ 其它字段不变。
    // 需求意图：lead 要求脱敏真验证、jq 真解析，不能只靠"测试全绿"；
    //           RedactingWriter 正是两个 layer 的 writer，验它就等于验真实落盘链路。
    #[test]
    fn jsonl_line_token_is_redacted_and_still_valid_json() {
        // 假 token 用拼接构造：既测脱敏正则，又不在源码里留"像真实凭据"的字面触发审计。
        let secret = format!("{}{}:{}", "bot", "123456", "AAFakeSecretTokenForJsonlTest_-XYZ");
        let json_line = format!(
            r#"{{"timestamp":"2026-12-15T00:00:00Z","level":"INFO","message":"request failed: https://api.telegram.org/{}/getUpdates","message_id":42}}"#,
            secret
        );
        let mut output = Vec::new();
        {
            let mut writer = RedactingWriter::new(&mut output);
            writer.write_all(json_line.as_bytes()).expect("写入失败");
            writer.flush().expect("flush 失败");
        }
        let redacted = String::from_utf8(output).expect("输出应为 UTF-8");
        assert!(!redacted.contains(secret.as_str()), "JSONL 行泄漏了明文 token: {}", redacted);
        assert!(redacted.contains("bot:<redacted>"), "未见脱敏标记: {}", redacted);
        let parsed: serde_json::Value =
            serde_json::from_str(redacted.trim_end()).expect("脱敏后仍应是合法 JSON");
        assert_eq!(parsed["message_id"], 42, "脱敏不能破坏其它 JSON 字段");
        assert!(parsed["message"]
            .as_str()
            .map(|msg| msg.contains("getUpdates"))
            .unwrap_or(false), "脱敏不能破坏 message 字段");
    }
}
