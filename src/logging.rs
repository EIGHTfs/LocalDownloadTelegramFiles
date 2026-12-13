// 日志初始化模块：控制台 + 按天滚动文件（非阻塞）。
// 需求：排查问题要有完整、结构化、可落盘的日志；WorkerGuard 必须存活到程序结束，
//      否则后台写盘线程提前关闭导致日志丢失。主函数是无限循环，guard 作为局部变量自然存活。
// 思路：registry 挂两层——console(带颜色) 与 file(无色、非阻塞)；级别默认 info，可用 RUST_LOG 覆盖。

use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

// 初始化日志系统，返回 WorkerGuard（调用方必须持有到程序结束）。
pub fn init_logging() -> tracing_appender::non_blocking::WorkerGuard {
    let file_appender = tracing_appender::rolling::daily("logs", "tg-dl.log");
    let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(filter)
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stdout)
                .with_target(false),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(non_blocking)
                .with_ansi(false)
                .with_target(false),
        )
        .init();
    guard
}
