// 大文件下载适配层：调用方只说"下载这个文件"，不关心底层走哪条通道。
// 需求意图：Bot API 有 20MB 下载上限，超过的文件取不到 file_path；但公开群的消息有 t.me 链接，
//          可交给外部下载器拉原文件。底层通道（Bot API / 公开链接 / 未来的 tgapi）会变，
//          业务层不应跟着改，故收敛到本模块单一入口。
// 设计约束（版本适配层）：
//   1. 通道按"信息量与可靠性"从高到低探测，命中即用，顺序写在 CHANNEL 注释里；
//   2. 命中打一次性日志 [large-file-source] channel=<name>，升级出问题时一眼看出走哪条路；
//   3. 拿不到不抛错、不编造默认值——返回 NeedsManual，由业务层决定降级动作；
//   4. 本层只负责"下载/给出下载线索",删除消息、去重记账等判定留在业务层。

use crate::api;
use anyhow::{anyhow, Context, Result as AnyResult};
use serde_json::Value;
use std::path::Path;

// 解析站请求必须带的浏览器头。
// 需求：解析站 proxy.php 校验 Referer/Origin/X-Requested-With/UA，缺一返回 403。
// 来源：实测抓取其 script.js 与请求验证；这四项是网页 fetch 正常带的头，补全即为普通浏览器行为。
const RESOLVER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

// 下载结果：业务层据此决定后续动作，不必知道底层通道。
// Downloaded  → 记去重、按配置删消息
// NeedsManual → 不删消息（消息要留着供链接下载），提示用户手动处理
pub enum DownloadOutcome {
    Downloaded(usize),
    NeedsManual { url: Option<String>, reason: String },
}

// 拼大文件手动下载链接。纯函数便于单测；username 去掉可能的 @ 前缀与首尾空白。
// 需求：Bot API 下不了大文件，需给出 t.me 公开消息链接供外部下载器使用。
// 思路：只做字符串拼接，不碰网络与配置；message_id 来自触发下载的那条消息。
fn manual_link(public_username: &str, message_id: i64) -> String {
    format!(
        "https://t.me/{}/{}",
        public_username.trim().trim_start_matches('@'),
        message_id
    )
}

// 从解析站响应 JSON 中取出直链；纯函数便于单测。
// 需求：解析站返回 {"success":true,"data":{"data":{"link":"...","file_name":"..."}}}，
//       嵌套较深且失败时结构不同，取不到就返回 None，不猜、不编造。
// 思路：只认 success=true 且 link 非空，其余一律 None，交给调用方降级。
fn resolver_direct_url(body: &str) -> Option<String> {
    let parsed: Value = serde_json::from_str(body).ok()?;
    if parsed.get("success") != Some(&Value::Bool(true)) {
        return None;
    }
    let link = parsed
        .get("data")
        .and_then(|d| d.get("data").or_else(|| Some(d)))
        .and_then(|d| d.get("link"))
        .and_then(Value::as_str)?;
    if link.is_empty() {
        None
    } else {
        Some(link.to_string())
    }
}

// 调解析站把 t.me 链接换成直链。
// 需求：模拟网页 fetch 的两步流程——先取 HMAC token，再 POST 解析。
// 思路：所有头与参数来自实测；token 4 分钟有效，每次现取。返回值 Only 直链，文件名等由调用方按需扩展。
async fn resolve_via_web(
    client: &reqwest::Client,
    resolver_base: &str,
    telegram_link: &str,
) -> AnyResult<Option<String>> {
    let proxy_url = resolver_base.trim_end_matches('/');
    let token_url = format!("{}/proxy.php?action=token", proxy_url);
    let common = |builder: reqwest::RequestBuilder| {
        builder
            .header("User-Agent", RESOLVER_UA)
            .header("X-Requested-With", "fetch")
            .header("Referer", format!("{}/", proxy_url))
            .header("Origin", proxy_url)
    };

    let token_resp = common(client.get(&token_url))
        .send()
        .await
        .context("解析站取 token 失败")?;
    let token_body = token_resp.text().await.context("读取解析站 token 失败")?;
    let token: Value = serde_json::from_str(&token_body).context("解析站 token 非 JSON")?;
    let token = token
        .get("token")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("解析站未返回 token"))?
        .to_string();

    let post_resp = common(client.post(&format!("{}/proxy.php", proxy_url)))
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(format!(
            "telegram_link={}&rt={}&hp=",
            urlencode(telegram_link),
            urlencode(&token)
        ))
        .send()
        .await
        .context("解析站解析请求失败")?;
    let post_body = post_resp.text().await.context("读取解析站响应失败")?;
    Ok(resolver_direct_url(&post_body))
}

// 最小 URL 编码：把需要百分号编码的字符转掉，避免引入额外依赖。
// 需求：t.me 链接一般只含 : / . - 数字字母，token 含 . 与十六进制，均安全；仍处理空格与常见特殊字符。
// 思路：逐字节编码非 unreserved 字符，够用且不引依赖。
fn urlencode(text: &str) -> String {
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

// 统一下载入口。
// 需求：小文件直接下，大文件给出可手动下载的线索；调用方不关心走哪条通道。
// 通道探测顺序（信息量从高到低）：
//   1. bot_api   —— 直接 getFile + 下载，最快；文件大小在 20MB 内时走这条
//   2. resolver   —— Bot API 失败 + 配了 RESOLVER_BASE + 公开 username：自动把 t.me 链接交给解析站换直链并下载
//   3. public_link —— 上面都不行时，返回 t.me/<username>/<message_id> 供用户手动处理
// 思路：逐通道尝试，失败继续下一个；全部拿不到时返回 NeedsManual{url:None}，不抛错给业务层。
pub async fn download(
    client: &reqwest::Client,
    api_base: &str,
    file_id: &str,
    message_id: i64,
    public_username: &str,
    resolver_base: &str,
    proxy_url: &str,
    save_path: &Path,
    resume: bool,
) -> AnyResult<DownloadOutcome> {
    // 通道 1：Bot API 直下。
    // 思路：命中即返回；失败（大文件/网络抖动）不在此处定性，交给后续通道兜底。
    match api::download_file(client, api_base, file_id, save_path).await {
        Ok(size) => {
            println!("[large-file-source] channel=bot_api");
            return Ok(DownloadOutcome::Downloaded(size));
        }
        Err(err) => {
            // 通道 2：自动解析站。配置齐全时把 t.me 链接换成直链并下载，全自动免手工。
            // 思路：解析失败不抛错，继续降级到通道 3 给用户手动链接。
            if !resolver_base.trim().is_empty() && !public_username.trim().is_empty() {
                let telegram_link = manual_link(public_username, message_id);
                match resolve_via_web(client, resolver_base, &telegram_link).await {
                    Ok(Some(direct)) => {
                        match curl_download(proxy_url, &direct, save_path, resume) {
                            Ok(bytes_written) => {
                                println!("[large-file-source] channel=resolver");
                                return Ok(DownloadOutcome::Downloaded(bytes_written));
                            }
                            Err(err) => eprintln!("[large-file-source] 直链下载失败（降级手动）: {:#}", err),
                        }
                    }
                    Ok(None) => eprintln!("[large-file-source] 解析站未返回直链，降级手动链接"),
                    Err(parse_err) => eprintln!("[large-file-source] 解析站调用失败: {}", parse_err),
                }
            }
            // 通道 3：公开消息链接。仅当配置了 username 才能拼出可手动下载的链接。
            // 思路：username 缺失时不能编造链接，返回 None 让业务层知道"没有可用兜底"。
            if !public_username.trim().is_empty() {
                println!("[large-file-source] channel=public_link");
                return Ok(DownloadOutcome::NeedsManual {
                    url: Some(manual_link(public_username, message_id)),
                    reason: err.to_string(),
                });
            }
            println!("[large-file-source] no-channel");
            return Ok(DownloadOutcome::NeedsManual {
                url: None,
                reason: err.to_string(),
            });
        }
    }
}

// 下载直链：委托给 curl 完成。
// 需求：大文件用 reqwest/rustls 读取直链会卡死或报 "error decoding response body"，
//       而 curl 对该 CDN 实测可靠（大文件可完整下载、支持断点续传）。
// 思路：curl 是项目自备工具（Linux/NAS/Termux 都有），用 Command 数组传参避免 shell 注入；
//       代理通过 --proxy 传入；下载后校验文件非空，避免错误页被当成功记录去重。
// 说明：这是同步阻塞调用，放在 tokio 的 spawn_blocking 之外会阻塞运行时——
//       但 download 已在异步函数中，改用 std::thread 会复杂化；curl 下载期间 bot 暂不处理其它消息，
//       对单实例小流量场景可接受（下载是主流程，不是并发要求）。
fn curl_download(
    proxy_url: &str,
    direct_url: &str,
    save_path: &Path,
    resume: bool,
) -> AnyResult<usize> {
    let mut command = std::process::Command::new("curl");
    command
        .arg("-fLsS")
        .arg("--retry").arg("3")
        .arg("--retry-delay").arg("2")
        .arg("--connect-timeout").arg("15")
        .arg("--max-time").arg("1800");
    // 续传：仅当文件已存在且状态标记为中断残留时用 -C -，让 curl 从断点继续而非重下。
    // 需求：中断的半成品要续传；全新文件不能带 -C -（否则 curl 可能报错或行为异常）。
    // 思路：resume=true 且目标文件存在才加 -C -；否则从头下。
    if resume && save_path.exists() {
        command.arg("-C").arg("-");
        println!("[large-file-source] 续传已有文件: {:?}", save_path);
    }
    command.arg("-o").arg(save_path);
    if !proxy_url.trim().is_empty() {
        command.arg("--proxy").arg(proxy_url);
    }
    command.arg(direct_url);

    let output = command
        .output()
        .context("执行 curl 失败（curl 是否在 PATH 中？）")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow!("curl 下载失败: {}", stderr.trim()));
    }

    let size = std::fs::metadata(save_path)
        .with_context(|| format!("读取下载文件失败: {:?}", save_path))?
        .len();
    if size == 0 {
        return Err(anyhow!("直链下载得到 0 字节"));
    }
    Ok(size as usize)
}

// ============================================================
// 单元测试：覆盖大文件手动下载链接的拼接。
// 运行环境：cargo test（纯字符串逻辑，无需网络）。
// 说明：测的是纯函数 manual_link，不测 download（那条链路涉及网络，属集成测试范畴）。
// ============================================================
#[cfg(test)]
mod tests {
    use super::*;

    // username 带 @ 前缀要去掉，message_id 原样进 URL。
    #[test]
    fn manual_link_strips_at_prefix() {
        assert_eq!(
            manual_link("@SomeGroup", 123),
            "https://t.me/SomeGroup/123"
        );
    }

    // username 首尾空白被 trim，不产生带空格的链接。
    #[test]
    fn manual_link_trims_whitespace() {
        assert_eq!(manual_link("  Group  ", 7), "https://t.me/Group/7");
    }

    // 解析站成功响应：从嵌套 data.data.link 取出直链。
    #[test]
    fn resolver_direct_url_success_nested() {
        let body = r#"{"success":true,"data":{"data":{"link":"https://dl.example/d/abc","file_name":"a.zip"}}}"#;
        assert_eq!(resolver_direct_url(body), Some("https://dl.example/d/abc".to_string()));
    }

    // 解析站成功但结构扁平时也能取（兼容 data.link）。
    #[test]
    fn resolver_direct_url_success_flat() {
        let body = r#"{"success":true,"data":{"link":"https://dl.example/d/flat"}}"#;
        assert_eq!(resolver_direct_url(body), Some("https://dl.example/d/flat".to_string()));
    }

    // 失败响应不编造链接。
    #[test]
    fn resolver_direct_url_failure_returns_none() {
        assert_eq!(resolver_direct_url(r#"{"success":false}"#), None);
        assert_eq!(resolver_direct_url("not json"), None);
    }

    // URL 编码：保留安全字符，编码特殊字符。
    #[test]
    fn urlencode_keeps_safe_encodes_special() {
        assert_eq!(urlencode("https://t.me/a/1?x=1&y=2"), "https%3A%2F%2Ft.me%2Fa%2F1%3Fx%3D1%26y%3D2");
    }

    // 直链下载实测（需环境变量提供直链与代理）：
    //   TEST_DIRECT_URL=<直链> TEST_PROXY_URL=<代理> cargo test -- --ignored
    // 默认忽略：直链有时效、依赖外部站，不进常规测试；用于手动验证解析通道最后一环。
    #[test]
    #[ignore]
    fn curl_download_real_url_when_provided() {
        let url = match std::env::var("TEST_DIRECT_URL") {
            Ok(value) if !value.is_empty() => value,
            _ => return,
        };
        let proxy = std::env::var("TEST_PROXY_URL").unwrap_or_default();
        let out = std::env::temp_dir().join(format!("tg-dl-curl-test-{}", std::process::id()));
        let written = super::curl_download(&proxy, &url, &out, false).expect("直链下载应成功");
        assert!(written > 0, "应下载到非零字节");
        assert_eq!(std::fs::metadata(&out).unwrap().len(), written as u64, "落盘大小应与返回一致");
        let _ = std::fs::remove_file(&out);
    }
}
