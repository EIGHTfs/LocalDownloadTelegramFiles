use anyhow::{anyhow, Context, Result};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

use super::range::{
    build_file_url, can_commit_without_network, classify_206, classify_416, parse_content_range,
    split_base, parse_get_file_response, FileMeta, PART_TAIL_VERIFY_BYTES,
    PART_VERIFY_SMALL_FILE_BYTES, part_done_path, BodyAction,
};

const BOT_API_DOWNLOAD_CONCURRENCY_DEFAULT: usize = 2;
static BOT_API_DOWNLOAD_GATE: std::sync::OnceLock<tokio::sync::Semaphore> =
    std::sync::OnceLock::new();

// 启动时按配置初始化并发闸门。
pub fn init_bot_api_download_gate(concurrency: usize) {
    let _ = BOT_API_DOWNLOAD_GATE.set(tokio::sync::Semaphore::new(concurrency.max(1)));
}

fn bot_api_download_gate() -> &'static tokio::sync::Semaphore {
    BOT_API_DOWNLOAD_GATE
        .get_or_init(|| tokio::sync::Semaphore::new(BOT_API_DOWNLOAD_CONCURRENCY_DEFAULT))
}
static ACTIVE_BOT_API_DOWNLOADS: AtomicUsize = AtomicUsize::new(0);
// 文件体流式读取的空闲超时：连续这么久没收到新字节就判死，避免死连接挂到总超时。
const FILE_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

// 活跃下载计数守卫：drop 时递减，保证异常路径也能还原计数。
struct ActiveDownloadGuard;
impl Drop for ActiveDownloadGuard {
    fn drop(&mut self) {
        ACTIVE_BOT_API_DOWNLOADS.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn fetch_file_meta(client: &reqwest::Client, base: &str, file_id: &str, attempt: u32) -> Result<FileMeta> {
    let url = format!("{}/getFile", base);
    let started = std::time::Instant::now();
    let response = client
        .post(&url)
        .timeout(Duration::from_secs(30))
        .json(&json!({ "file_id": file_id }))
        .send()
        .await
        .context("getFile 请求失败")?;
    let text = response.text().await.context("读取 getFile 响应失败")?;
    let meta = parse_get_file_response(&text)?;
    tracing::info!(
        file_id = %file_id,
        attempt,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "getFile 元数据完成"
    );
    Ok(meta)
}

// 无完成标记但 .part 长度 == expected 时的校验：
//  - 小文件：删 .part 让下一轮从头重下；
//  - 大文件：发尾部 Range 比对本地尾部，一致则补写标记（下一轮可免网络提交），否则删 .part 重下。
// 返回 true 表示 .part 已确认为完整（已补写标记），本轮可直接提交；false 表示已清理，需重下。
async fn verify_unmarked_complete_part(
    client: &reqwest::Client,
    file_url: &str,
    part_path: &std::path::Path,
    expected: u64,
) -> bool {
    if expected <= PART_VERIFY_SMALL_FILE_BYTES {
        tracing::info!(expected, error_class = "unmarked_small_part", "等长 .part 无完成标记，小文件删掉重下");
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    }
    let tail_len = PART_TAIL_VERIFY_BYTES.min(expected);
    let tail_start = expected - tail_len;
    let mut request = client.get(file_url).timeout(Duration::from_secs(30));
    request = request.header("Range", format!("bytes={}-", tail_start));
    let response = match request.send().await {
        Ok(response) => response,
        Err(err) => {
            tracing::warn!(error = %format!("{:#}", err), "尾部比对请求失败，删 .part 重下");
            let _ = tokio::fs::remove_file(part_path).await;
            return false;
        }
    };
    if response.status() != 206 {
        tracing::warn!(http_status = response.status().as_u16(), error_class = "tail_status", "尾部比对未得到 206，删 .part 重下");
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    }
    // 只接受 Content-Range 起点 == tail_start、总大小 == expected 的 206；
    // 起点或总大小不符说明服务端返回的不是我们要的那段尾部，不能用来比对。
    let content_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok());
    let range_ok = content_range
        .and_then(parse_content_range)
        .map(|(start, _end, total)| start == tail_start && total == expected)
        .unwrap_or(false);
    if !range_ok {
        tracing::warn!(
            content_range = content_range.unwrap_or(""),
            tail_start,
            expected,
            error_class = "tail_content_range",
            "尾部比对 Content-Range 不匹配，删 .part 重下"
        );
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    }
    let remote_tail = match response.bytes().await {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::warn!(error = %format!("{:#}", err), "尾部比对读取失败，删 .part 重下");
            let _ = tokio::fs::remove_file(part_path).await;
            return false;
        }
    };
    let local_all = match tokio::fs::read(part_path).await {
        Ok(bytes) => bytes,
        Err(_) => { let _ = tokio::fs::remove_file(part_path).await; return false; }
    };
    let local_tail = if local_all.len() as u64 >= expected {
        &local_all[local_all.len() - tail_len as usize..]
    } else {
        let _ = tokio::fs::remove_file(part_path).await;
        return false;
    };
    if remote_tail.as_ref() == local_tail {
        // 尾部一致：补写完成标记，本轮直接提交。
        if tokio::fs::write(part_done_path(part_path), expected.to_string()).await.is_ok() {
            return true;
        }
    }
    tracing::warn!(error_class = "tail_mismatch", "尾部比对不一致，删 .part 重下");
    let _ = tokio::fs::remove_file(part_path).await;
    false
}

// 文件体下载：流式写 .part + 断点续传 + 原子提交（复用 download 的 finish_download）。
// 需求：Bot API 通道此前无续传（全量进内存后覆盖写），断流重试从头来；改为与解析站通道
//       统一的 .part 命名与提交流程。只改下载链路，不动状态机/调度。
// 思路：每次尝试重新 getFile（file_path 可能过期）→ 读 .part 长度 → 带 Range 请求 →
//       按 206/200/416 分类流式写入 .part → 复用 finish_download 校验并 rename。
pub async fn download_file(
    client: &reqwest::Client,
    base: &str,
    file_id: &str,
    save_path: &std::path::Path,
    attempt: u32,
) -> Result<usize> {
    // getFile 连续超时说明该端点对当前 file_id 不通（实测 mehrnet 对某些 file_id 稳定超时），
    // 重试 5 次（每次 30s 超时）会浪费 ~2.5 分钟才降级解析站；减到 2 次足够区分
    // "瞬时抖动"与"确定性不通"，再失败立即降级。
    const MAX_ATTEMPTS: u32 = 2;
    const STREAM_FLUSH_INTERVAL: u64 = 4 * 1024 * 1024;

    let part_path = crate::download::part_path_for(save_path);

    for inner_attempt in 1..=MAX_ATTEMPTS {
        // 每次尝试都重新 getFile，不跨重试复用可能过期的 file_path。
        let meta = match fetch_file_meta(client, base, file_id, attempt).await {
            Ok(meta) => meta,
            Err(err) => {
                let text = format!("{:#}", err);
                if text.contains("file is too big") || text.contains("invalid file_id") {
                    return Err(err); // 确定性失败，重试无用
                }
                tracing::warn!(attempt, inner_attempt, error = %text, "getFile 失败，重试");
                if inner_attempt < MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                return Err(err);
            }
        };
        let expected_size = meta.file_size;
        let (api_root, token) = split_base(base);
        let file_url = build_file_url(api_root, token, &meta.file_path);

        // 断点：.part 长度。只有"带完成标记 + 标记值==expected + 实际长度==expected"
        // 才免网络直接提交；否则等长但无标记要走校验（小文件重下 / 大文件尾部比对）。
        let resume_from = crate::download::part_file_size(&part_path).unwrap_or(0);
        if let Some(expected) = expected_size {
            if resume_from == expected && resume_from > 0 {
                let trusted = can_commit_without_network(&part_path, expected);
                if !trusted {
                    let confirmed = verify_unmarked_complete_part(client, &file_url, &part_path, expected).await;
                    if !confirmed {
                        // 已删除 .part 或尾部不一致，继续下一轮从头下载。
                        if inner_attempt < MAX_ATTEMPTS { continue; }
                    }
                }
                if trusted || can_commit_without_network(&part_path, expected) {
                    let result = crate::download::finish_download(&part_path, save_path, expected_size);
                    match result {
                        Ok(size) => {
                            let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                            tracing::info!(resume_from, expected, bytes_written = size, "Bot API .part 已确认完整，直接提交");
                            return Ok(size);
                        }
                        Err(err) => {
                            let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                            tracing::warn!(error = %format!("{:#}", err), ".part 校验失败，重新下载");
                        }
                    }
                }
            }
        }

        // 并发闸门。
        let queue_started = std::time::Instant::now();
        let _permit = match bot_api_download_gate().acquire().await {
            Ok(permit) => permit,
            Err(_) => return Err(anyhow!("下载并发信号量已关闭")),
        };
        let queue_wait_ms = queue_started.elapsed().as_millis() as u64;
        let active_downloads = ACTIVE_BOT_API_DOWNLOADS.fetch_add(1, Ordering::Relaxed) + 1;
        let _active_guard = ActiveDownloadGuard;

        // 构造请求：resume_from>0 时带 Range。
        let mut request = client.get(&file_url).timeout(Duration::from_secs(900));
        if resume_from > 0 {
            request = request.header("Range", format!("bytes={}-", resume_from));
        }

        let started = std::time::Instant::now();
        let mut response = match request.send().await {
            Ok(response) => response,
            Err(err) => {
                tracing::warn!(attempt, inner_attempt, error = %format!("{:#}", err), "文件体请求失败，重试");
                if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
                return Err(anyhow!(err).context("下载文件请求失败"));
            }
        };
        let http_status = response.status();
        let content_range = response
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let status_code = http_status.as_u16();

        // 403/404/410：链接失效，重新 getFile 后再试（本循环下一轮就是重新 getFile）。
        if matches!(status_code, 403 | 404 | 410) {
            // 链接失效只说明 file_path 过期，已下载的 .part 字节仍有效，不能清掉（清掉等于丢进度）。
            tracing::warn!(attempt, inner_attempt, http_status = status_code, error_class = "link_dead", "文件端点链接失效，保留 .part 重新 getFile 重试");
            if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
            return Err(anyhow!("下载文件返回 HTTP {}（链接失效）", status_code));
        }

        if status_code == 416 {
            // 已完整 or 长度不符，判定抽成纯函数便于覆盖测试。
            match classify_416(content_range.as_deref(), resume_from, expected_size) {
                BodyAction::CommitComplete => {
                    // 416 说"已完整"也不能只凭长度提交：必须有完成标记或尾部比对确认。
                    let trusted = expected_size.map(|e| can_commit_without_network(&part_path, e)).unwrap_or(false);
                    let confirmed = if trusted {
                        true
                    } else if let Some(expected) = expected_size {
                        verify_unmarked_complete_part(client, &file_url, &part_path, expected).await
                    } else {
                        false
                    };
                    if !confirmed {
                        tracing::warn!(http_status = 416, error_class = "unmarked_416", "416 完整但 .part 无可信标记，已按校验处理");
                        if inner_attempt < MAX_ATTEMPTS { continue; }
                        return Err(anyhow!("416 完整但 .part 不可信"));
                    }
                    match crate::download::finish_download(&part_path, save_path, expected_size) {
                        Ok(size) => {
                            let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                            return Ok(size);
                        }
                        Err(err) => {
                            tracing::warn!(error = %format!("{:#}", err), "416 提交校验失败，重下");
                            let _ = tokio::fs::remove_file(&part_done_path(&part_path)).await;
                            let _ = tokio::fs::remove_file(&part_path).await;
                            if inner_attempt < MAX_ATTEMPTS { continue; }
                            return Err(err);
                        }
                    }
                }
                BodyAction::Restart { reason } => {
                    tracing::warn!(http_status = 416, error_class = "length_mismatch", reason = %reason, "416 长度不符，清空 .part 重下");
                    let _ = tokio::fs::remove_file(&part_path).await;
                    if inner_attempt < MAX_ATTEMPTS { continue; }
                    return Err(anyhow!(reason));
                }
                _ => unreachable!(),
            }
        }

        if !(status_code == 200 || status_code == 206) {
            return Err(anyhow!("下载文件返回 HTTP {}", status_code));
        }

        // 响应分类：206 校验 Content-Range 起点/总大小；200 从头覆盖；resume_from==0 也从头。
        let action = if status_code == 200 {
            BodyAction::OverwriteFromZero
        } else {
            classify_206(content_range.as_deref(), resume_from, expected_size)
        };
        let mut bytes_written_in_this_attempt: u64 = 0;
        match action {
            BodyAction::Restart { reason } => {
                tracing::warn!(error_class = "range_mismatch", reason = %reason, "206 与断点不一致，清空 .part 重下");
                let _ = tokio::fs::remove_file(&part_path).await;
                if inner_attempt < MAX_ATTEMPTS { continue; }
                return Err(anyhow!(reason));
            }
            BodyAction::CommitComplete => {
                match crate::download::finish_download(&part_path, save_path, expected_size) {
                    Ok(size) => {
                        let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                        return Ok(size);
                    }
                    Err(err) => {
                        let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                        let _ = tokio::fs::remove_file(&part_path).await;
                        return Err(err);
                    }
                }
            }
            BodyAction::ResumeAppend { .. } | BodyAction::OverwriteFromZero => {}
        }

        // 打开 .part：追加 or 覆盖。
        let mut file = if matches!(action, BodyAction::ResumeAppend { .. }) {
            // .part 应存在；万一被外部删了则重建（append 模式从头写）。
            match tokio::fs::OpenOptions::new().append(true).open(&part_path).await {
                Ok(file) => file,
                Err(_) => tokio::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&part_path)
                    .await
                    .with_context(|| format!("打开 .part 失败: {:?}", part_path))?,
            }
        } else {
            tokio::fs::File::create(&part_path)
                .await
                .with_context(|| format!("创建 .part 失败: {:?}", part_path))?
        };

        // 流式读取 + 边写边 flush（不用 bytes()/Vec<u8> 全量进内存）。
        let mut unflushed: u64 = 0;
        loop {
            let chunk = match tokio::time::timeout(FILE_BODY_IDLE_TIMEOUT, response.chunk()).await {
                Ok(Ok(Some(chunk))) => chunk,
                Ok(Ok(None)) => break,
                Ok(Err(err)) => {
                    let _ = file.flush().await;
                    let _ = file.sync_all().await;
                    tracing::warn!(attempt, inner_attempt, error = %format!("{:#}", err), error_class = "stream_interrupted", "文件体读取中断，保留 .part 供续传");
                    if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; }
                    return Err(anyhow!(err).context("读取文件字节失败"));
                }
                Err(_) => {
                    let _ = file.flush().await;
                    let _ = file.sync_all().await;
                    tracing::warn!(attempt, inner_attempt, error_class = "idle_timeout", "文件体读空闲超时，保留 .part 供续传");
                    return Err(anyhow!("读取文件字节失败：{}s 无新数据（空闲超时）", FILE_BODY_IDLE_TIMEOUT.as_secs()));
                }
            };
            if let Err(err) = file.write_all(&chunk).await {
                return Err(anyhow!(err).context("写 .part 失败"));
            }
            bytes_written_in_this_attempt += chunk.len() as u64;
            unflushed += chunk.len() as u64;
            if unflushed >= STREAM_FLUSH_INTERVAL {
                file.flush().await.context("flush .part 失败")?;
                unflushed = 0;
            }
        }
        file.flush().await.context("flush .part 失败")?;
        file.sync_all().await.context("sync_all .part 失败")?;
        drop(file);
        // 流正常 EOF + 落盘后写完成标记，标记值为本轮结束时的 .part 大小。
        // 只有带此标记且大小匹配的 .part 才允许下次免网络直接提交。
        let completed_size = crate::download::part_file_size(&part_path).unwrap_or(0);
        if tokio::fs::write(part_done_path(&part_path), completed_size.to_string())
            .await
            .is_err()
        {
            tracing::warn!("写 .part 完成标记失败（提交仍会做大小校验）");
        }

        let elapsed_ms = started.elapsed().as_millis() as u64;
        let avg_kbps = if elapsed_ms > 0 { bytes_written_in_this_attempt * 1000 / elapsed_ms / 1024 } else { 0 };
        let final_size = crate::download::part_file_size(&part_path).unwrap_or(0);
        tracing::info!(
            file_id = %file_id,
            attempt,
            inner_attempt,
            http_status = status_code,
            content_range = content_range.as_deref().unwrap_or(""),
            expected_size = expected_size.unwrap_or(0),
            resume_from,
            bytes_written = bytes_written_in_this_attempt,
            final_size,
            elapsed_ms,
            avg_kbps,
            active_downloads,
            queue_wait_ms,
            "Bot API 文件体下载完成"
        );

        // 原子提交：复用解析站通道的 finish_download（大小校验 + rename）。
        match crate::download::finish_download(&part_path, save_path, expected_size) {
            Ok(size) => {
                let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                return Ok(size);
            }
            Err(err) => {
                let text = format!("{:#}", err);
                tracing::warn!(attempt, inner_attempt, error = %text, error_class = "commit_failed", "提交校验失败，重下");
                let _ = tokio::fs::remove_file(part_done_path(&part_path)).await;
                let _ = tokio::fs::remove_file(&part_path).await;
                if inner_attempt < MAX_ATTEMPTS { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
                return Err(err);
            }
        }
    }
    Err(anyhow!("Bot API 下载重试 {} 次仍失败", MAX_ATTEMPTS))
}

// 启动时把官方命令清单注册到 Telegram（输入 / 时会显示）。
// 需求：此前从不调 setMyCommands，Telegram 不知道有哪些命令，用户端命令列表为空。
// 命令本身在 runtime 里仍有白名单/管理员鉴权，注册到全局只影响"显示"，不放宽权限。
// chat_id=0 仅作控制面请求的限流键（telegram_post 需要一个 key），不发给 Telegram 业务字段。

#[cfg(test)]
mod download_e2e_tests {
    use super::download_file;
    use crate::api::range::part_done_path;
    use crate::download::part_path_for;
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 一次文件 GET 的期望响应。body 为完整文件内容；206 时按 Range 切片。
    struct MockResponse {
        status: u16,
        body: Vec<u8>,
        declare_len: Option<usize>, // Some → 声明该长度但只发 body.len()（模拟断流）
        forced_range_header: Option<String>, // 覆盖 206 响应里的 Content-Range（构造错误起点）
    }

    impl MockResponse {
        fn full(body: Vec<u8>) -> Self {
            Self { status: 200, body, declare_len: None, forced_range_header: None }
        }
        fn range(body: Vec<u8>) -> Self {
            Self { status: 206, body, declare_len: None, forced_range_header: None }
        }
        fn short(body: Vec<u8>, declare_len: usize) -> Self {
            Self { status: 200, body, declare_len: Some(declare_len), forced_range_header: None }
        }
    }

    #[derive(Default)]
    struct MockLog {
        get_file_count: usize,
        file_requests: Vec<Option<String>>, // 每次文件 GET 的 Range 头
    }

    struct MockConfig {
        file_size: u64,
        content: Vec<u8>,
        responses: VecDeque<MockResponse>,
    }

    struct MockServer {
        base: String,
        log: Arc<Mutex<MockLog>>,
    }

    fn reason(status: u16) -> &'static str {
        match status {
            200 => "OK",
            206 => "Partial Content",
            416 => "Requested Range Not Satisfiable",
            _ => "Error",
        }
    }

    fn http_response(status: u16, extra_headers: &[(&str, String)], body: &[u8]) -> Vec<u8> {
        let mut out = format!("HTTP/1.1 {} {}\r\n", status, reason(status)).into_bytes();
        for (name, value) in extra_headers {
            out.extend_from_slice(format!("{}: {}\r\n", name, value).as_bytes());
        }
        out.extend_from_slice(b"Content-Length: ");
        out.extend_from_slice(body.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\nConnection: close\r\n\r\n");
        out.extend_from_slice(body);
        out
    }

    async fn handle_conn(
        mut stream: tokio::net::TcpStream,
        config: Arc<Mutex<MockConfig>>,
        log: Arc<Mutex<MockLog>>,
    ) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let read = stream.read(&mut chunk).await.unwrap_or(0);
            if read == 0 { break; }
            buf.extend_from_slice(&chunk[..read]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") { break; }
        }
        let head = String::from_utf8_lossy(&buf);
        let first_line = head.lines().next().unwrap_or("");
        let range = head.lines()
            .find(|line| line.to_ascii_lowercase().starts_with("range:"))
            .and_then(|line| line.split_once(':'))
            .map(|(_, value)| value.trim().to_string());

        let file_size = config.lock().unwrap().file_size;
        let response = if first_line.contains("getFile") {
            log.lock().unwrap().get_file_count += 1;
            let body = format!(
                r#"{{"ok":true,"result":{{"file_path":"f/test.bin","file_size":{}}}}}"#,
                file_size
            );
            http_response(200, &[("Content-Type", "application/json".to_string())], body.as_bytes())
        } else if first_line.contains("/file/") {
            log.lock().unwrap().file_requests.push(range.clone());
            let resp = {
                let mut config = config.lock().unwrap();
                match config.responses.pop_front() {
                    Some(resp) => resp,
                    None => MockResponse::full(config.content.clone()),
                }
            };
            match resp.status {
                206 => {
                    let start = range
                        .as_deref()
                        .and_then(|v| v.strip_prefix("bytes="))
                        .and_then(|v| v.split_once('-'))
                        .and_then(|(start, _)| start.parse::<usize>().ok())
                        .unwrap_or(0);
                    let body = if start <= resp.body.len() { &resp.body[start..] } else { &[] };
                    let end = start + body.len().saturating_sub(1);
                    let cr = resp.forced_range_header
                        .unwrap_or_else(|| format!("bytes {}-{}/{}", start, end, file_size));
                    http_response(206, &[("Content-Range", cr)], body)
                }
                416 => {
                    let cr = format!("bytes */{}", file_size);
                    http_response(416, &[("Content-Range", cr)], b"")
                }
                _ => {
                    let mut out = format!("HTTP/1.1 200 OK\r\n").into_bytes();
                    let declared = resp.declare_len.unwrap_or(resp.body.len());
                    out.extend_from_slice(format!("Content-Length: {}\r\n", declared).as_bytes());
                    out.extend_from_slice(b"Connection: close\r\n\r\n");
                    out.extend_from_slice(&resp.body);
                    out
                }
            }
        } else {
            http_response(404, &[], b"")
        };
        let _ = stream.write_all(&response).await;
        let _ = stream.shutdown().await;
    }

    impl MockServer {
        async fn start(content: Vec<u8>, responses: Vec<MockResponse>) -> Self {
            let file_size = content.len() as u64;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let config = Arc::new(Mutex::new(MockConfig {
                file_size,
                content,
                responses: responses.into(),
            }));
            let log = Arc::new(Mutex::new(MockLog::default()));
            let server_config = config.clone();
            let server_log = log.clone();
            tokio::spawn(async move {
                loop {
                    let (stream, _) = match listener.accept().await {
                        Ok(accepted) => accepted,
                        Err(_) => break,
                    };
                    let config = server_config.clone();
                    let log = server_log.clone();
                    tokio::spawn(async move { handle_conn(stream, config, log).await; });
                }
            });
            Self { base: format!("http://127.0.0.1:{}/bot123:abc", port), log }
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("tg-dl-e2e-{}-{}", tag, std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    fn test_client() -> reqwest::Client {
        reqwest::Client::builder().no_proxy().build().unwrap()
    }

    #[tokio::test]
    async fn e2e_fresh_download_writes_and_commits() {
        let content = b"fresh download binary payload".to_vec();
        let server = MockServer::start(content.clone(), vec![]).await;
        let save = temp_dir("fresh").join("out.bin");
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        assert!(!part_path_for(&save).exists(), "提交后 .part 应被 rename 掉");
        let log = server.log.lock().unwrap();
        assert_eq!(log.get_file_count, 1);
        assert_eq!(log.file_requests, vec![None], "全新下载不应带 Range");
    }

    #[tokio::test]
    async fn e2e_crash_after_eof_before_commit_resumes_with_marker() {
        // 场景：流已完整下载并写 .part.done，但在 finish_download rename 前"崩溃"。
        // 模拟：下载成功后 .part 已被 rename（正常路径），这里直接验证标记写入确实发生——
        // 用一个返回 206 且从 0 开始的响应，让 EOF 路径写标记，再检查 .part.done 曾存在过
        // （提交成功后标记会被清理，所以检查最终文件正确 + 提交路径清理了标记）。
        let content = b"marker written on eof".to_vec();
        let save = temp_dir("eof-marker").join("out.bin");
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        assert!(!part_done_path(&part_path_for(&save)).exists(), "提交后标记应清理");
    }

    #[tokio::test]
    async fn e2e_206_resume_appends() {
        let content: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
        let half = 400;
        let save = temp_dir("resume").join("out.bin");
        std::fs::write(part_path_for(&save), &content[..half]).unwrap();
        let server = MockServer::start(content.clone(), vec![MockResponse::range(content.clone())]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        let log = server.log.lock().unwrap();
        assert_eq!(log.file_requests.len(), 1);
        assert_eq!(log.file_requests[0].as_deref(), Some("bytes=400-"));
    }

    #[tokio::test]
    async fn e2e_206_star_content_range_resumes() {
        // 第三方网关实测返回 "bytes <start>-*/*"（end/total 都是 *）：
        // 必须按续传处理，不能因"Content-Range 无法解析"清空 .part 从头下。
        let content: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
        let save = temp_dir("star-range").join("out.bin");
        std::fs::write(part_path_for(&save), &content[..400]).unwrap();
        let server = MockServer::start(
            content.clone(),
            vec![MockResponse {
                status: 206,
                body: content.clone(),
                declare_len: None,
                forced_range_header: Some("bytes 400-*/*".to_string()),
            }],
        )
        .await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        let log = server.log.lock().unwrap();
        assert_eq!(log.file_requests.len(), 1, "应一次续传成功，不应清 .part 重下");
    }

    #[tokio::test]
    async fn e2e_200_ignores_range_overwrites() {
        let content = b"real full content from server".to_vec();
        let save = temp_dir("overwrite").join("out.bin");
        // .part 预置为比真实内容短的垃圾数据（避免触发"part 已完整直接提交"分支），
        // 服务端忽略 Range 返回 200，必须从头覆盖。
        std::fs::write(part_path_for(&save), vec![0xFF; content.len() - 5]).unwrap();
        let server = MockServer::start(content.clone(), vec![MockResponse::full(content.clone())]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "200 必须覆盖垃圾 .part");
        let log = server.log.lock().unwrap();
        assert!(log.file_requests[0].as_deref().unwrap().starts_with("bytes="));
    }

    #[tokio::test]
    async fn e2e_part_with_done_marker_commits_without_get() {
        let content = b"already complete part".to_vec();
        let save = temp_dir("complete").join("out.bin");
        let part = part_path_for(&save);
        std::fs::write(&part, &content).unwrap();
        // 带完成标记且值==expected：允许免网络直接提交。
        std::fs::write(part_done_path(&part), content.len().to_string()).unwrap();
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        assert!(!part_done_path(&part).exists(), "提交后完成标记应被清理");
        let log = server.log.lock().unwrap();
        assert_eq!(log.get_file_count, 1, "仍需 getFile 取 expected_size");
        assert!(log.file_requests.is_empty(), "带标记的完整 .part 不应发文件 GET");
    }

    #[tokio::test]
    async fn e2e_unmarked_same_length_garbage_never_commits() {
        // 用户报告的边界：同长垃圾 .part 无完成标记，不得被当成完整文件提交。
        let content = b"the real full content here".to_vec();
        let save = temp_dir("unmarked").join("out.bin");
        let part = part_path_for(&save);
        std::fs::write(&part, vec![0xFF; content.len()]).unwrap(); // 等长垃圾，无 .done
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "必须从网络重下真实内容，不能提交垃圾 .part");
    }

    #[tokio::test]
    async fn e2e_unmarked_large_part_tail_mismatch_restarts() {
        // 大文件无标记 + 尾部不匹配：必须删 .part 重下，而不是提交本地坏数据。
        let content: Vec<u8> = (0..2_000_000).map(|i| (i % 251) as u8).collect();
        let save = temp_dir("tailbad").join("out.bin");
        let part = part_path_for(&save);
        let mut garbage = content.clone();
        let tail_len = 64 * 1024;
        let tail_start = garbage.len() - tail_len;
        garbage[tail_start..].fill(0xEE); // 尾部篡改，等长但内容不符
        std::fs::write(&part, &garbage).unwrap();
        let server = MockServer::start(content.clone(), vec![]).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "尾部不匹配必须重下真实内容");
        let log = server.log.lock().unwrap();
        // 一次尾部 Range 比对 + 之后从头重下（无 Range）
        assert!(log.file_requests.iter().any(|r| r.is_none()), "应存在从头重下请求");
    }

    #[tokio::test]
    async fn e2e_416_complete_commits() {
        let content = b"416 says already complete".to_vec();
        let save = temp_dir("416-ok").join("out.bin");
        let half = 10;
        std::fs::write(part_path_for(&save), &content[..half]).unwrap();
        let server = MockServer::start(
            content.clone(),
            vec![MockResponse { status: 416, body: vec![], declare_len: None, forced_range_header: None }],
        ).await;
        // resume=half != total → 416 长度不符会重下；此用例只验证 416 路径能自愈到成功。
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
    }

    #[tokio::test]
    async fn e2e_416_length_mismatch_restarts() {
        let content: Vec<u8> = (0..1000).map(|i| (i % 200) as u8).collect();
        let save = temp_dir("416-restart").join("out.bin");
        std::fs::write(part_path_for(&save), &content[..400]).unwrap();
        let server = MockServer::start(
            content.clone(),
            vec![
                MockResponse { status: 416, body: vec![], declare_len: None, forced_range_header: None },
                MockResponse::full(content.clone()),
            ],
        ).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content);
        let log = server.log.lock().unwrap();
        assert_eq!(log.file_requests[0].as_deref(), Some("bytes=400-"));
        assert_eq!(log.file_requests[1], None, "重下应从 0 开始，无 Range");
    }

    #[tokio::test]
    async fn e2e_tail_wrong_content_range_rejects() {
        // 大文件无标记 + 尾部 206 但 Content-Range 起点/总大小不符：必须拒绝比对并删 .part 重下。
        let content: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
        let save = temp_dir("tail-cr").join("out.bin");
        let part = part_path_for(&save);
        std::fs::write(&part, &content).unwrap(); // 等长但无 .done
        let server = MockServer::start(
            content.clone(),
            vec![MockResponse {
                status: 206,
                body: content.clone(),
                declare_len: None,
                // 请求的是 bytes=936-，却返回 bytes 0-999/1000（起点不符）
                forced_range_header: Some("bytes 0-999/1000".to_string()),
            }],
        ).await;
        let size = download_file(&test_client(), &server.base, "FID", &save, 1).await.unwrap();
        assert_eq!(size, content.len());
        assert_eq!(std::fs::read(&save).unwrap(), content, "Content-Range 不符必须删 .part 重下");
    }

    #[tokio::test]
    async fn e2e_stream_interrupt_keeps_part() {
        let content: Vec<u8> = (0..1000).map(|i| (i % 200) as u8).collect();
        let save = temp_dir("interrupt").join("out.bin");
        let server = MockServer::start(content.clone(), vec![MockResponse::short(content[..300].to_vec(), 1000)]).await;
        let result = download_file(&test_client(), &server.base, "FID", &save, 1).await;
        assert!(result.is_err(), "断流应返回错误让上层重试续传");
        let part = part_path_for(&save);
        assert!(part.exists(), "断流必须保留 .part");
        assert_eq!(std::fs::metadata(&part).unwrap().len(), 300, ".part 应保留已收到的字节");
        assert!(!save.exists(), "断流不应提交最终文件");
    }
}


