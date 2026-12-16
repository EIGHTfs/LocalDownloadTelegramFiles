use anyhow::{anyhow, Context, Result as AnyResult};
use std::path::Path;
use std::time::Instant;

use crate::error_policy;

use super::files::{finish_download, part_file_size, part_path_for, write_direct_url_file};

// curl 传输中断（18=内容长度不符 / 56=接收失败）最多从断点续传重试几次。
// 需求：裸 --retry 每次都从头下，大文件会反复归零；改成有上限的 -C - 循环，既不无限卡住也不重下。
const CURL_TRANSFER_RETRY_LIMIT: usize = 3;
// 断流后重试间隔：给对端与网络一点恢复时间，避免立刻重连又断在同一位置。
const CURL_RETRY_DELAY_MS: u64 = 1000;
// 单次 curl 的连接/总超时：沿用原实现的量级，避免把 5xx/限流站拖到超时才换站。
const CURL_CONNECT_TIMEOUT_SECS: u64 = 15;
const CURL_MAX_TIME_SECS: u64 = 1800;
// 低速保护：连续 60 秒平均速度低于 10 KiB/s 就判死（curl 28），避免死连接挂到总超时。
const CURL_SPEED_LIMIT_BYTES_PER_SEC: u64 = 10 * 1024;
const CURL_SPEED_TIME_SECS: u64 = 60;
// curl 下载并发闸门：并发上限来自配置（启动时初始化，默认 8），超出排队。
const CURL_DOWNLOAD_CONCURRENCY_DEFAULT: usize = 8;
static CURL_DOWNLOAD_GATE: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();

pub(super) fn init_curl_download_gate(concurrency: usize) {
    let _ = CURL_DOWNLOAD_GATE.set(tokio::sync::Semaphore::new(concurrency.max(1)));
}

fn curl_download_gate() -> &'static tokio::sync::Semaphore {
    CURL_DOWNLOAD_GATE
        .get_or_init(|| tokio::sync::Semaphore::new(CURL_DOWNLOAD_CONCURRENCY_DEFAULT))
}
// --write-out 元数据前缀：body 用 -o 落盘，stdout 只有这一行结构化状态。
const CURL_META_PREFIX: &str = "__CURL_META__";

// 在阻塞线程池执行 curl，避免同步下载占住 tokio worker。
// 需求：curl 的 Command::output() 会阻塞调用线程；下载直接跑在 worker 上时，
//       多个大文件并发就能占满 worker，使定时删除/状态回复等异步任务无线程可用。
// 思路：spawn_blocking 把阻塞调用交给独立阻塞线程池；参数先转成 owned 值再移入闭包，
//       await 返回后错误分类、直链缓存、续传等原有逻辑保持不变。
pub(super) async fn download_via_curl_blocking(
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
    // 全局并发闸门：限制同时进行的 curl 下载数，超出排队（记录排队等待时间）。
    let queue_started = Instant::now();
    let _permit = curl_download_gate()
        .acquire()
        .await
        .map_err(|_| anyhow!("curl 下载并发信号量已关闭"))?;
    let queue_wait_ms = queue_started.elapsed().as_millis() as u64;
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
        queue_wait_ms,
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

// 从直链提取主机部分：日志只记 host，避免把带签名的完整 URL 写进统计日志。
pub(super) fn extract_url_host(url: &str) -> String {
    let after_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let host = after_scheme.split('/').next().unwrap_or(after_scheme);
    let host = host.split('@').last().unwrap_or(host);
    host.split(':').next().unwrap_or(host).to_string()
}

// MB/s = 字节数 / 秒；耗时为 0 时避免除零，按 0 记。
pub(super) fn transfer_speed_mbps(size_bytes: usize, duration_ms: u64) -> f64 {
    if duration_ms == 0 {
        return 0.0;
    }
    size_bytes as f64 / (duration_ms as f64 / 1000.0) / (1024.0 * 1024.0)
}

// 下载直链：委托给 curl 完成，传输中断时从 .part 断点续传而非从头下。
// 需求：大文件用 reqwest/rustls 容易卡死；curl 对目标 CDN 可靠且支持 Range。
// 思路：不再依赖 resume 参数——只要 .part 存在且非空就带 -C -；curl18/56 断流时
//       在同一个 .part 上有限次续传，5xx/429 立刻失败交上层换站；成功后 rename。
pub(super) fn curl_download(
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
        // 直链（含签名/token）经 stdin 的 curl 配置传入（-K -），不落命令行，
        // 避免在 ps / /proc 暴露；其它参数仍在命令行。
        let mut command = build_curl_command(proxy_url, &part_path, resume_from_part);
        command.arg("-K").arg("-");
        command.stdin(std::process::Stdio::piped());
        command.stdout(std::process::Stdio::piped());
        command.stderr(std::process::Stdio::piped());
        let mut child = command
            .spawn()
            .context("执行 curl 失败（curl 是否在 PATH 中？）")?;
        if let Some(mut stdin) = child.stdin.take() {
            use std::io::Write as _;
            let config = format!("url = \"{}\"\n", escape_curl_config_value(direct_url));
            if let Err(err) = stdin.write_all(config.as_bytes()) {
                tracing::warn!(error = %err, "把直链写入 curl stdin 失败");
            }
        }
        let output = child.wait_with_output().context("等待 curl 结束失败")?;
        let meta = parse_curl_meta(&output.stdout);

        if output.status.success() {
            if let Some(meta) = &meta {
                tracing::info!(
                    http_code = meta.http_code,
                    size_download = meta.size_download,
                    time_total = meta.time_total,
                    speed_download = meta.speed_download,
                    "curl 传输完成"
                );
            }
            return finish_download(&part_path, save_path, expected_size);
        }

        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        // 把结构化状态并入错误文本：便于 error_policy 按真实 HTTP 码分类（429/5xx）。
        let meta_note = match &meta {
            Some(meta) => format!(" [http_code={} size_download={}]", meta.http_code, meta.size_download),
            None => String::new(),
        };
        // curl(33) 判定要区分真/假：
        // 实测 14 次 curl(33) 全是 http_code=202（站点返回排队/限流 JSON，curl 带 -C - 收到非
        // 206 就误报"不支持 Range"）。这类绝不能当 RANGE_UNSUPPORTED，否则会清掉大 .part 从头下。
        // 只有 http_code 是 200/206（服务端真返回了字节但拒绝 Range）才算真的不支持 Range。
        let is_33 = resume_from_part && curl_error_codes(&stderr).contains(&33);
        let http_code = meta.as_ref().map(|value| value.http_code).unwrap_or(0);
        if is_33 && (http_code == 200 || http_code == 206 || http_code == 0) {
            tracing::warn!(http_code, error = %stderr, "直链确认不支持 Range，交上层换站重新解析");
            return Err(anyhow!("curl 下载失败: {}{} [RANGE_UNSUPPORTED]", stderr, meta_note));
        }
        if is_33 {
            tracing::warn!(http_code, error = %stderr, "curl(33) 实为站点排队/限流响应，按普通失败换站（不清 .part）");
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

        return Err(anyhow!("curl 下载失败: {}{}", stderr, meta_note));
    }
}

// 构造单次 curl 请求：参数用数组传递避免 shell 注入；是否带 -C - 只看 .part 当前大小。
// 需求：resume 状态字段可能漏传/误传，物理 .part 才是唯一可靠的续传依据。
pub(super) fn build_curl_command(
    proxy_url: &str,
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
        .arg(CURL_MAX_TIME_SECS.to_string())
        .arg("--speed-limit")
        .arg(CURL_SPEED_LIMIT_BYTES_PER_SEC.to_string())
        .arg("--speed-time")
        .arg(CURL_SPEED_TIME_SECS.to_string())
        .arg("--write-out")
        .arg(format!(
            "\n{CURL_META_PREFIX} http_code=%{{http_code}} size_download=%{{size_download}} time_total=%{{time_total}} speed_download=%{{speed_download}}\n"
        ));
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
    command
}

// curl --write-out 输出的结构化状态（stdout 只有这一行，body 用 -o 落盘）。
#[derive(Debug, Clone, Copy, Default)]
struct CurlMeta {
    http_code: u16,
    size_download: u64,
    time_total: f64,
    speed_download: f64,
}

fn parse_curl_meta(stdout: &[u8]) -> Option<CurlMeta> {
    let text = String::from_utf8_lossy(stdout);
    let line = text.lines().find(|line| line.starts_with(CURL_META_PREFIX))?;
    let mut meta = CurlMeta::default();
    let mut found = false;
    for token in line.split_whitespace().skip(1) {
        let Some((key, value)) = token.split_once('=') else { continue };
        match key {
            "http_code" => {
                meta.http_code = value.parse().unwrap_or(0);
                found = true;
            }
            "size_download" => meta.size_download = value.parse().unwrap_or(0),
            "time_total" => meta.time_total = value.parse().unwrap_or(0.0),
            "speed_download" => meta.speed_download = value.parse().unwrap_or(0.0),
            _ => {}
        }
    }
    found.then_some(meta)
}

// curl 配置文件值转义：双引号内需转义 \ 与 "。
fn escape_curl_config_value(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

// 解析 curl(NN) 错误码：错误信息里可能混入多个码，按出现顺序全部返回。
pub(super) fn curl_error_codes(error_text: &str) -> Vec<u16> {
    let lower = error_text.to_ascii_lowercase();
    lower
        .split("curl: (")
        .skip(1)
        .filter_map(|segment| segment.chars().take_while(|ch| ch.is_ascii_digit()).collect::<String>().parse::<u16>().ok())
        .collect()
}

// 只把传输层断流列为可续传重试；5xx/429 被 -f 转成 curl(22)，不能重试。
pub(super) fn is_resumable_transfer_error(error_text: &str) -> bool {
    let codes = curl_error_codes(error_text);
    codes.contains(&18) || codes.contains(&56) || error_text.contains("transfer closed")
}
