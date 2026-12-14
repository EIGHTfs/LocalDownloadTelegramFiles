// 日志初始化模块：控制台 + 按天滚动文件（非阻塞）+ token 脱敏。
// 需求：排查问题要有完整、结构化、可落盘的日志；WorkerGuard 必须存活到程序结束，
//      否则后台写盘线程提前关闭导致日志丢失。主函数是无限循环，guard 作为局部变量自然存活。
// 脱敏：reqwest 错误链会把完整 bot token 带进日志，用 RedactingMakeWriter 包装所有 writer，
//      在写入时把 bot<id>:<secret> 替换成 bot:<redacted>。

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
    let file_appender = tracing_appender::rolling::daily("logs", "tg-dl.log");
    let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(filter)
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(RedactingMakeWriter::new(std::io::stdout))
                .with_target(false),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(RedactingMakeWriter::new(non_blocking))
                .with_ansi(false)
                .with_target(false),
        )
        .init();
    guard
}
