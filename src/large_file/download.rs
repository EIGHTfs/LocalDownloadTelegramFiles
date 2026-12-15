use crate::api;
use crate::config::{ResolverProtocol, ResolverSite};
use crate::dedup::DownloadCoordinator;
use crate::error_policy;
use anyhow::{anyhow, Result as AnyResult};
use std::path::Path;

use super::curl::download_via_curl_blocking;
use super::files::{
    part_file_size_for_path, part_path_for, should_restart_part, skip_bot_api_for,
};
use super::health::ResolverHealth;
use super::resolver::{
    apply_action, extract_expire_at, manual_link, now_unix_secs, poll_path_from_error,
    poll_queued_download, resolve_poll_url, resolve_semaphore, resolve_via_site,
    DEFAULT_LINK_TTL_SECS,
};

// 下载结果：业务层据此决定后续动作，不必知道底层通道。
// Downloaded  → 记去重、按配置删消息
// NeedsManual → 不删消息（消息要留着供链接下载），提示用户手动处理
pub enum DownloadOutcome {
    Downloaded(usize),
    NeedsManual { url: Option<String>, reason: String },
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
    // 解析站/直链下载用直连 client（不走代理）：Telegram 需要代理，但解析站经代理
    // 节点 IP 会被 Cloudflare 拦成 403（实测免费节点全 403），本机直连解析站可用。
    resolver_client: &reqwest::Client,
    api_base: &str,
    file_id: &str,
    unique_id: &str,
    message_id: i64,
    known_size: Option<u64>,
    bot_api_limit_mb: u64,
    public_username: &str,
    resolver_sites: &[ResolverSite],
    health: &ResolverHealth,
    coordinator: &DownloadCoordinator,
    download_dir: &Path,
    save_path: &Path,
    _resume: bool,
) -> AnyResult<DownloadOutcome> {
    // 大小分流：已知超过 Bot API 上限（getFile 仅支持 ≤20MB）的大文件，
    // 直接跳过 Bot API 走解析站——避免大文件白试一次 getFile 并堵在解析队列；
    // 小文件与未知大小仍先走 Bot API（小文件直接下完，不占解析队列）。
    // 需求：批量转发时小文件不再排队等大文件解析，大小由消息本身决定。
    let skip_bot_api = skip_bot_api_for(known_size, bot_api_limit_mb);
    if skip_bot_api {

        tracing::info!(
            channel = "resolver",
            size_bytes = known_size.unwrap_or(0),
            "已知大文件，跳过 Bot API 直接走解析站"
        );
    }
    // 通道 1：Bot API 直下。
    // 小文件优先走 Bot API（不占解析额度）；超时/网络抖动等瞬时失败重试 2 次
    // （file is too big 是确定性失败，不重试）；全失败才降级解析站并记录原因。
    let bot_api_result = if skip_bot_api {
        Err(anyhow!("file is too big: {} bytes", known_size.unwrap_or(0)))
    } else {
        let mut result = api::download_file(client, api_base, file_id, save_path, 1).await;
        for attempt in 1..=2u32 {
            match &result {
                Ok(_) => break,
                Err(err) => {
                    // 超过 20MB 的已在 skip_bot_api_for 之前跳过，走到这里的失败都是瞬时错误，直接重试。
                    tracing::warn!(attempt, error = %format!("{:#}", err), "Bot API 下载失败，重试");
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
            result = api::download_file(client, api_base, file_id, save_path, attempt + 1).await;
        }
        result
    };
    match bot_api_result {
        Ok(size) => {
            tracing::info!(channel = "bot_api", "下载路径");
            return Ok(DownloadOutcome::Downloaded(size));
        }
        Err(err) => {
            // 已知大文件跳过 Bot API 时上面已记过原因，不重复告警；其余失败记录原因。
            if !skip_bot_api {
                tracing::warn!(error = %format!("{:#}", err), "Bot API 下载失败，降级尝试解析站");
            }
            // 通道 2：自动解析站（多站 + 优先级 + 同级随机 + 动态健康度）。
            // 需求：限制少体验好的站优先；某站报错/限流就临时降权并换下一个站。
            // 思路：逐个候选站尝试（每次重新 pick，跳过惩罚期站点），成功即返回；全失败才降级手动链接。
            if !resolver_sites.is_empty() && !public_username.trim().is_empty() {
                let telegram_link = manual_link(public_username, message_id);
                // 缓存复用：解析前先看同一文件是否有未过期的直链，命中则跳过解析，
                // 直接走 curl 下载，保住解析站每日有限的免费额度。
                // 缓存键用 file_id：它在调用方（tasks.rs）稳定传入，且与解析站的 t.me 链接一一对应，
                // 同一文件重复下载时命中同一条缓存记录。
                let cache_key = file_id;
                // 换站字节流一致性：记录上一站给出的 size，供新站比较后决定是否清 .part 重下。
                let mut last_expected_size: Option<u64> = None;
                if let Some(cached) = coordinator.get_cached_link(cache_key) {
                    // 缓存命中：不再单独打"下载路径"，开始尝试事件里带 cache=hit 与站点信息。
                    match download_via_curl_blocking(
                        "",
                        &cached.url,
                        save_path,
                        unique_id,
                        download_dir,
                        "cached",
                        cached.size,
                        "resolver",
                        None,
                        "hit",
                        None,
                        None,
                    ).await {
                        Ok(bytes_written) => {
                            return Ok(DownloadOutcome::Downloaded(bytes_written));
                        }
                        Err(cache_err) => {
                            // 缓存直链失效（过期/被删）不能让整次下载失败，落到解析站重新换链。
                            eprintln!("[large-file-source] 缓存直链下载失败，转解析站重新解析: {:#}", cache_err);
                        }
                    }
                } else if let Some(partial) = coordinator.get_partial_link(cache_key) {
                    // 中断快照复用：重转/重启时没有成功缓存，就用上次断流前存下的直链接着下。
                    // 需求：.part 与直链要配对保留，否则用户重新转发只能从头下。
                    // 部分缓存：partial_bytes 并入"开始下载尝试"日志，避免丢失续传诊断信息。
                    match download_via_curl_blocking(
                        "",
                        &partial.url,
                        save_path,
                        unique_id,
                        download_dir,
                        "partial",
                        partial.size,
                        "resolver",
                        None,
                        "partial",
                        None,
                        Some(partial.partial_bytes),
                    ).await {
                        Ok(bytes_written) => {
                            return Ok(DownloadOutcome::Downloaded(bytes_written));
                        }
                        Err(cache_err) => {
                            eprintln!("[large-file-source] 中断直链续传失败，转解析站重新解析: {:#}", cache_err);
                        }
                    }
                }
                // 尝试次数上限 = 站点数，避免无限循环。
                // 解析串行：全局 Semaphore(1) 保证同时只有 1 个解析请求在飞。
                // 关键：选站(pick)必须放在锁内——先拿锁，再看各站当前冷却/惩罚状态来选站、
                //       等冷却、标记，全程持锁。若在锁外 pick，多个并发任务会读到同一份过期状态，
                //       都选中同一站且都认为"不用等"，导致连续请求同一站、冷却/轮转全部失效。
                // 注意：只在调用解析站时持锁，缓存命中与直链下载不占锁（下载可并行）。
                // 换站优先：某站直链不支持 Range（curl 33）时不在此站清 .part 重下，
                // 而是换下一站重新解析；全站都 33 才清 .part 从头再跑一轮（最多两轮，防死循环）。
                let mut saw_range_unsupported = false;
                for _round in 0..2 {
                for _ in 0..resolver_sites.len() {
                    let direct = {
                        let _permit = resolve_semaphore().acquire().await;
                        // 锁内重新选站：此刻其它任务已释放锁，状态是最新的。
                        let Some((site, cooldown)) = health.pick(resolver_sites) else { break };
                        let base = site.base.as_str();
                        let priority = site.priority;
                        // 全站都在冷却时 pick 返回冷却最短的站 + 需等待时长；持锁等它冷却完。
                        if !cooldown.is_zero() {
                            tokio::time::sleep(cooldown).await;
                        }
                        // 等完再标记：确保同站下一次 pick 能看到本次解析时刻。
                        health.mark_resolved(base);
                        // 冷却起点日志：打在 mark 之后、HTTP 请求之前，用于精确核对同一站的
                        // 两次真实发起间隔是否 ≥ interval_ms（"解析出直链"是完成时刻，含解析耗时差，不能直接比）。
                        tracing::info!(
                            channel = "resolver",
                            site = %base,
                            priority,
                            interval_ms = site.interval_ms,
                            "发起解析（冷却起点）"
                        );
                        match resolve_via_site(resolver_client, &site, &telegram_link).await {
                            Ok((direct, expected_size)) => {
                                // "解析通道成功"已合并进下载阶段的"开始下载尝试"事件。
                                (direct, expected_size, site.clone())
                            }
                            Err(parse_err) => {
                                // 站点原始响应体已在错误文本里，工厂据此分类真实原因
                                // （如 post no longer exists = InvalidLink，不该当限流降权）。
                                let text = format!("{:#}", parse_err);
                                let (kind, action) = error_policy::handle(&text);
                                tracing::warn!(site = %base, kind = %kind, error = %text, "解析站解析失败");
                                apply_action(health, &base, action);
                                continue;
                            }
                        }
                    }; // permit 释放：后面的下载不占解析锁，可并行
                    let (direct, expected_size, site) = direct;
                    let base = site.base.as_str();
                    let priority = site.priority;

                    // 换站续传保护：新站 size 已知时，旧 .part 已到/超过新 size，或前后两站 size 不一致，
                    // 说明字节流版本不同，清掉 .part 从头下载；size 一致（或未知）才沿用 -C - 续传。
                    let part_size = part_file_size_for_path(save_path).unwrap_or(0);
                    if should_restart_part(part_size, expected_size, last_expected_size) {
                        tracing::warn!(
                            channel = "resolver",
                            site = %base,
                            part_size,
                            expected_size = expected_size.unwrap_or(0),
                            last_expected_size = last_expected_size.unwrap_or(0),
                            "换站大小不一致，清空 .part 从头下载"
                        );
                        let _ = std::fs::remove_file(&part_path_for(save_path));
                    }
                    last_expected_size = expected_size.or(last_expected_size);

                    let expire_at = extract_expire_at(&direct, None)
                        .unwrap_or_else(|| now_unix_secs() + DEFAULT_LINK_TTL_SECS);
                    // "解析出直链"合并进"开始下载尝试"：完整 URL 只在 DEBUG 输出，
                    // 不再每条 INFO 都带（token/签名不进常规日志）。
                    match download_via_curl_blocking(
                        "",
                        &direct,
                        save_path,
                        unique_id,
                        download_dir,
                        &base,
                        expected_size,
                        "resolver",
                        Some(priority),
                        "miss",
                        Some(expire_at),
                        None,
                    ).await {
                        Ok(bytes_written) => {
                            // 解析成功且下载完成：把直链与过期时刻存进缓存，下次同文件直接复用。
                            coordinator.save_link(cache_key, direct.clone(), expire_at, expected_size);
                            return Ok(DownloadOutcome::Downloaded(bytes_written));
                        }
                        Err(err) => {
                            // 解析到直链但没下完：立刻把直链与 .part 断点存成快照，供下次续传。
                            // 需求：中断后直链不能丢；保存时不能顶掉已有的成功缓存。
                            let partial_bytes = part_file_size_for_path(save_path).unwrap_or(0);
                            coordinator.save_partial_link(
                                cache_key,
                                direct.clone(),
                                expire_at,
                                partial_bytes,
                                expected_size,
                            );
                            // org 排队协议：下载响应是 queued JSON 时，原 URL 只是排队入口。
                            // 需求：轮询 poll 到 ready 后取真实直链重新下载，并把真实直链写缓存。
                            // 思路：轮询在解析锁外、不计粗粒度降权；失败按错误工厂分类换站。
                            let error_text = format!("{:#}", err);
                            if matches!(site.protocol, ResolverProtocol::JsonSameHost) {
                                if let Some(poll_path) = poll_path_from_error(&error_text) {
                                    let poll_url = resolve_poll_url(base, &poll_path);
                                    match poll_queued_download(resolver_client, &poll_url, message_id).await {
                                        Ok(()) => {
                                            // 排队就绪：重新请求原 download URL（token 已指向准备好的文件），
                                            // poll 响应本身不含直链字段。
                                            let real_direct_owned = direct.clone();
                                            match download_via_curl_blocking(
                                                "",
                                                &direct,
                                                save_path,
                                                unique_id,
                                                download_dir,
                                                &base,
                                                expected_size,
                                                "resolver",
                                                Some(priority),
                                                "queued_poll",
                                                Some(expire_at),
                                                None,
                                            ).await {
                                                Ok(bytes_written) => {
                                                    // 排队就绪后的真实直链可能与首次解析的不同：过期时间从真实直链
                                                    // 自身的时间戳提取能实际查到就不猜；取不到才回退首次的值。
                                                    let real_expire_at = extract_expire_at(&real_direct_owned, None)
                                                        .unwrap_or(expire_at);
                                                    coordinator.save_link(
                                                        cache_key,
                                                        real_direct_owned,
                                                        real_expire_at,
                                                        expected_size,
                                                    );
                                                    return Ok(DownloadOutcome::Downloaded(bytes_written));
                                                }
                                                Err(poll_download_err) => {
                                                    // 失败日志已由 download_via_curl_blocking 统一输出（带 duration/kind/error），
                                                    // 这里只做错误分类与降权业务，不再重复打 warn。
                                                    let text = format!("{:#}", poll_download_err);
                                                    let (_kind, action) = error_policy::handle(&text);
                                                    apply_action(health, &base, action);
                                                    continue;
                                                }
                                            }
                                        }
                                        Err(poll_err) => {
                                            let text = format!("{:#}", poll_err);
                                            let (kind, action) = error_policy::handle(&text);
                                            tracing::warn!(site = %base, kind = %kind, error = %text, "排队轮询失败");
                                            apply_action(health, &base, action);
                                            continue;
                                        }
                                    }
                                }
                            }
                            // 直链下载失败：错误工厂分类（429/5xx/curl18/确定性），
                            // 按 Action 决定降权时长与是否换站；InvalidLink 不降权（换站无用）。
                            // 失败日志已由 download_via_curl_blocking 统一输出，这里只做分类与降权业务。
                            let text = error_text;
                            let (kind, action) = error_policy::handle(&text);
                            if kind == error_policy::ErrorKind::RangeUnsupported {
                                saw_range_unsupported = true;
                                tracing::warn!(site = %base, "直链不支持 Range，换站重试（不清 .part）");
                            }
                            apply_action(health, &base, action);
                        }
                    }
                }
                // 一轮下来若曾遇到"直链不支持 Range"，说明各站直链大多不支持续传：
                // 清掉 .part，从头再跑一轮（这次 -C - 不会带 Range，不会再 33）。
                if saw_range_unsupported {
                    tracing::warn!("各站直链均不支持 Range，清空 .part 从头下载（最后一轮）");
                    let _ = std::fs::remove_file(&part_path_for(save_path));
                    saw_range_unsupported = false;
                    continue;
                }
                break;
                }
            }
            // 通道 3：公开消息链接。仅当配置了 username 才能拼出可手动下载的链接。
            // 思路：username 缺失时不能编造链接，返回 None 让业务层知道"没有可用兜底"。
            if !public_username.trim().is_empty() {
                tracing::info!(channel = "public_link", "下载路径");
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
