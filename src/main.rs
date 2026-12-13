// tg-dl-bot 主程序：只做流程组装——加载配置→建 HTTP 客户端→跑消息主循环。
// 需求意图：把想保存的文件转发进自建群，bot 自动下载到本地；下载成功后按配置删除群里那条消息。
// 设计约束：各职责实现在 lib crate（src/lib.rs 暴露的模块），这里只编排，不放具体实现；
//          独立测试文件放在 tests/，可直接 import lib 的 pub 模块。免 Telegram API ID（走 Bot API）。

use anyhow::{Context, Result};
use local_download_telegram_files::{api, dedup, large_file, message};
use local_download_telegram_files::config::Config;
use serde_json::Value;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    // 加载全部配置（token/代理/下载目录等），配置错误在此明确暴露。
    // 需求：敏感凭证来自本地文件/环境，不写死在代码里。
    let config = Config::load()?;
    // 项目名从 Cargo.toml 的包名读取，改包名时日志自动跟随，不在代码里写死。
    println!(
        "{} 启动：下载目录 {:?}，下载后删除 {}，白名单群数 {}，按来源分目录 {}",
        env!("CARGO_PKG_NAME"),
        config.download_dir,
        config.delete_after,
        config.allowed_chats.len(),
        config.group_by_source
    );
    if config.allowed_chats.is_empty() {
        eprintln!("警告：白名单为空，当前配置将拒绝处理所有群的文件消息");
    }

    // 构建 HTTP 客户端：有代理就走代理，否则直连。
    // 需求：当前环境到 Telegram 直连不通，必须支持 HTTPS_PROXY。
    // 思路：rustls-tls 为纯 Rust TLS，避免链接系统 openssl；超时覆盖长轮询。
    let mut builder = reqwest::Client::builder()
        .timeout(config.client_timeout)
        .connect_timeout(config.client_connect_timeout);
    if !config.proxy_url.trim().is_empty() {
        let proxy = reqwest::Proxy::all(&config.proxy_url)
            .with_context(|| format!("代理地址无效: {}", config.proxy_url))?;
        builder = builder.proxy(proxy);
        println!("使用代理: {}", config.proxy_url);
    }
    let client = builder.build().context("构建 HTTP 客户端失败")?;

    // 下载协调器：状态表 + 双重锁，防止同一文件被并发下载（含跨进程）；中断的可续传。
    // 需求：先防并发，再判续传——这是明确的顺序要求。
    // 思路：coordinator 内部 Mutex 管状态、锁目录做跨进程互斥；不再用旧 seen HashSet。
    let coordinator = dedup::DownloadCoordinator::new(&config.download_dir);
    println!("下载协调器就绪（状态文件: {:?}）", config.download_dir.join(".seen.json"));

    // 解析站健康度：跨消息共享，某站失败后临时降权、换站，恢复后回到原优先级。
    // 需求：动态判定体验，不让一个限流中的站持续拖慢下载。
    let resolver_health = large_file::ResolverHealth::default();

    // 启动自动恢复：重启后不该要求用户重新转发，bot 自己从状态表恢复未完成任务。
    // 需求：用户明确要求"重启就续传"——bot 知道消息（状态表里有完整上下文）。
    // 思路：recoverable_tasks 取出锁已失效的 pending 任务，逐个重新占用并续传；
    //       恢复不删消息（消息可能还在群里，交给正常流程处理）。
    let recoverable = coordinator.recoverable_tasks();
    if !recoverable.is_empty() {
        println!("检测到 {} 个未完成下载任务，自动恢复", recoverable.len());
        for task in recoverable {
            // 恢复时重新走 try_acquire 拿锁（此刻锁已失效，应成功）；resume=true 强制续传。
            let (acquired, _) = coordinator.try_acquire(&task);
            if !acquired {
                continue;
            }
            let save_path = std::path::PathBuf::from(&task.save_path);
            let ok = process_task(
                &client,
                &config,
                &resolver_health,
                &coordinator,
                &task,
                &save_path,
                true, // 恢复即续传
            )
            .await;
            println!("恢复任务 {} : {}", task.name, if ok { "成功" } else { "失败，保留消息待重试" });
        }
    }
    // .part 兜底：状态表丢失时，扫描残留的半成品并告警。
    // 需求：状态文件损坏/丢失时仍能发现"有没下完的文件"，不静默忽略；
    //       但 .part 文件名推不出 message_id/直链，无法自动换站续传——故只告警，提示人工处理。
    let orphan_parts = dedup::scan_part_files(&config.download_dir);
    for part in &orphan_parts {
        eprintln!("发现无状态记录的半成品（无法自动恢复，请人工处理）: {:?}", part);
    }

    // 长轮询主循环：offset 用"已处理 update_id + 1"推进，保证消息不重不漏。
    // 需求：稳定收消息且失败能自恢复；无消息时长轮询自然挂起，不空转打爆 API。
    let mut offset: i64 = 0;
    loop {
        let updates = match api::get_updates(&client, &config.base, offset, config.poll_timeout).await {
            Ok(value) => value,
            Err(err) => {
                // 打印完整错误链（{:#} 展开 source chain），代理/TLS 排障时能一眼看到根因。
                eprintln!("拉取更新失败，3 秒后重试: {:#}", err);
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };

        let empty = Vec::new();
        let list = updates.as_array().unwrap_or(&empty);
        for update in list {
            let update_id = update.get("update_id").and_then(Value::as_i64).unwrap_or(0);
            if update_id >= offset {
                offset = update_id + 1;
            }

            // 只处理普通 message 更新；文件都在 message 里。
            let Some(msg) = update.get("message") else { continue };
            let Some(chat_id) = msg
                .get("chat")
                .and_then(|chat| chat.get("id"))
                .and_then(Value::as_i64)
            else {
                continue;
            };
            let Some(message_id) = msg.get("message_id").and_then(Value::as_i64) else {
                continue;
            };

            // /mychatid 命令：回复当前 chat 的 id，方便使用者把群加入白名单。
            // 需求：使用者不知道往白名单填什么；命令让他自助获取，是白名单机制可用性的关键。
            // 思路：命令处理放在白名单之前——未授权的群也能查自己 id（否则没法申请授权）。
            //       纯文字命令，不含文件，处理完直接 continue。
            if let Some(text) = msg.get("text").and_then(Value::as_str) {
                if text.trim().starts_with("/mychatid") {
                    let reply = format!("此群 chat_id: {}", chat_id);
                    if let Err(err) =
                        api::send_message(&client, &config.base, chat_id, &reply).await
                    {
                        eprintln!("回复 /mychatid 失败: {}", err);
                    }
                    continue;
                }
            }

            // 白名单过滤：只有显式授权的群才处理文件。
            // 需求：白名单为空 = 拒绝所有（安全默认，避免 bot 被拉进任意群就下载）。
            // 思路：白名单外的群直接跳过，不下载不删消息，也不打印文件相关日志（避免噪音）。
            if !config.allowed_chats.contains(&chat_id) {
                continue;
            }

            let Some(meta) = message::extract_file_meta(msg) else {
                continue;
            };

            // 先算落盘路径，再构造完整任务上下文交给协调器占用下载权。
            // 需求：状态表要存 save_path 才能重启恢复；所以 path_for_message 必须在 try_acquire 前。
            // 路径决策集中在 message::path_for_message，按来源群分目录由 GROUP_BY_SOURCE 控制。
            let save_path = message::path_for_message(
                &config.download_dir,
                msg,
                &meta.name,
                &meta.file_unique_id,
                config.group_by_source,
                &config.dir_template,
            );
            // 完整任务上下文：重启恢复所需（file_id/message_id/name/save_path/unique_id）。
            // 思路：try_acquire 内部用 Mutex + 锁目录原子判断；acquired=false 说明已 done 或正在下载，跳过。
            let task = dedup::PendingTask {
                file_id: meta.file_id.clone(),
                file_unique_id: meta.file_unique_id.clone(),
                message_id,
                name: meta.name.clone(),
                save_path: save_path.to_string_lossy().to_string(),
            };
            let (acquired, resume) = coordinator.try_acquire(&task);

            // 下载结果决定消息去留：只有大文件需手动下载时保留消息，其余情况（已下载/被占用）按配置删。
            // 注意：被占用(acquired=false)时不删消息——对方可能还在下，删了没法追溯。
            let mut keep_for_manual = false;
            if !acquired {
                println!("跳过（已完成或正在下载中）: {} (unique_id={})", meta.name, meta.file_unique_id);
                keep_for_manual = true;
            } else {
                if resume {
                    println!("检测到中断残留，续传: {} (unique_id={})", meta.name, meta.file_unique_id);
                }
                let ok = process_task(
                    &client,
                    &config,
                    &resolver_health,
                    &coordinator,
                    &task,
                    &save_path,
                    resume,
                )
                .await;
                if !ok {
                    // 需手动下载：保留消息，不删。
                    keep_for_manual = true;
                }
            }

            // 按配置删除原消息；大文件需手动下载时 keep_for_manual=true，消息保留供下载。
            if config.delete_after && !keep_for_manual {
                if let Err(err) =
                    api::delete_message(&client, &config.base, chat_id, message_id).await
                {
                    eprintln!("删除消息失败 (message_id={}): {}", message_id, err);
                }
            }
        }
    }
}

// 处理一个已占用下载权的任务：下载 → 更新状态 → 返回是否成功。
// 需求：主循环与启动恢复共用同一逻辑，避免两处实现漂移。
// 思路：下载统一走适配层；成功 mark_done、失败 mark_failed；Err 只告警不让 bot 退出。
async fn process_task(
    client: &reqwest::Client,
    config: &Config,
    health: &large_file::ResolverHealth,
    coordinator: &dedup::DownloadCoordinator,
    task: &dedup::PendingTask,
    save_path: &std::path::Path,
    resume: bool,
) -> bool {
    let outcome = match large_file::download(
        client,
        &config.base,
        &task.file_id,
        task.message_id,
        &config.public_group_username,
        &config.resolver_sites,
        health,
        &config.proxy_url,
        save_path,
        resume,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(err) => {
            eprintln!("下载流程异常 (file={}, message_id={}): {:#}", task.name, task.message_id, err);
            large_file::DownloadOutcome::NeedsManual {
                url: if config.public_group_username.is_empty() {
                    None
                } else {
                    Some(format!("https://t.me/{}/{}", config.public_group_username, task.message_id))
                },
                reason: err.to_string(),
            }
        }
    };
    match outcome {
        large_file::DownloadOutcome::Downloaded(size) => {
            println!(
                "已下载: {:?} ({} 字节) [message_id={}]",
                save_path, size, task.message_id
            );
            coordinator.mark_done(&task.file_unique_id);
            true
        }
        large_file::DownloadOutcome::NeedsManual { url, reason } => {
            eprintln!("下载失败 (file={}, message_id={}): {}", task.name, task.message_id, reason);
            match url {
                Some(link) => eprintln!("  → 大文件请手动下载: {}", link),
                None => eprintln!("  → 未配置公开群 username，无法生成手动下载链接"),
            }
            coordinator.mark_failed(&task.file_unique_id);
            false
        }
    }
}
