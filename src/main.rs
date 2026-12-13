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

    // 去重集合启动时载入一次，整个进程共享；下载成功后追加并落盘。
    // 需求：同一文件重复转发只下一份，且重启后仍记得已下载过的文件。
    let mut seen = dedup::load_seen(&config.download_dir);
    println!("已载入去重记录: {} 条", seen.len());

    // 长轮询主循环：offset 用"已处理 update_id + 1"推进，保证消息不重不漏。
    // 需求：稳定收消息且失败能自恢复；无消息时长轮询自然挂起，不空转打爆 API。
    let mut offset: i64 = 0;
    loop {
        let updates = match api::get_updates(&client, &config.base, offset, config.poll_timeout).await {
            Ok(value) => value,
            Err(err) => {
                eprintln!("拉取更新失败，3 秒后重试: {}", err);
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

            // 去重：file_unique_id 相同即同一文件，跳过下载但仍按配置删消息。
            // 需求：同一文件重复转发只下一份（file_id 每次转发都变，不能用来判断）。
            let is_duplicate = seen.contains(&meta.file_unique_id);
            // 路径决策集中在 message::path_for_message，按来源群分目录由 GROUP_BY_SOURCE 控制。
            let save_path = message::path_for_message(
                &config.download_dir,
                msg,
                &meta.name,
                &meta.file_unique_id,
                config.group_by_source,
                &config.dir_template,
            );

            // 下载结果决定消息去留：只有大文件需手动下载时保留消息，其余情况（已下载/重复）按配置删。
            // 需求：t.me 链接随消息存在，删了大文件就没法下载了。
            let mut keep_for_manual = false;
            if is_duplicate {
                println!("跳过重复文件: {} (unique_id={})", meta.name, meta.file_unique_id);
            } else {
                // 下载统一走适配层：小文件走 Bot API，大文件适配层给出 t.me 手动链接线索。
                // 业务层不关心底层通道，只按 outcome 决定记账与是否删消息。
                match large_file::download(
                    &client,
                    &config.base,
                    &meta.file_id,
                    message_id,
                    &config.public_group_username,
                    &save_path,
                )
                .await?
                {
                    large_file::DownloadOutcome::Downloaded(size) => {
                        println!(
                            "已下载: {:?} ({} 字节) [chat_id={} message_id={}]",
                            save_path, size, chat_id, message_id
                        );
                        // 下载成功后立即记录指纹；写失败只告警，不影响已下载的文件。
                        seen.insert(meta.file_unique_id.clone());
                        if let Err(err) = dedup::save_seen(&config.download_dir, &seen) {
                            eprintln!("保存去重记录失败: {}", err);
                        }
                    }
                    large_file::DownloadOutcome::NeedsManual { url, reason } => {
                        eprintln!("下载失败 (file={}, message_id={}): {}", meta.name, message_id, reason);
                        match url {
                            Some(link) => eprintln!("  → 大文件请手动下载: {}", link),
                            None => eprintln!("  → 未配置公开群 username，无法生成手动下载链接"),
                        }
                        // 需手动下载：保留消息，不删。
                        keep_for_manual = true;
                    }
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
