// tg-dl-bot 主程序：只做流程组装——加载配置→建 HTTP 客户端→跑消息主循环。
// 需求意图：把想保存的文件转发进自建群，bot 自动下载到本地；下载成功后按配置删除群里那条消息。
// 设计约束：各职责已拆到独立模块（config/api/model/dedup/message），这里只编排，不放具体实现。
//          免 Telegram API ID（走 Bot API）；平台无关（reqwest + rustls，不依赖系统 openssl）。

mod api;
mod config;
mod dedup;
mod message;
mod model;

use anyhow::{Context, Result};
use config::Config;
use serde_json::Value;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    // 加载全部配置（token/代理/下载目录等），配置错误在此明确暴露。
    // 需求：敏感凭证来自本地文件/环境，不写死在代码里。
    let config = Config::load()?;
    // 项目名从 Cargo.toml 的包名读取，改包名时日志自动跟随，不在代码里写死。
    println!(
        "{} 启动：下载目录 {:?}，下载后删除 {}",
        env!("CARGO_PKG_NAME"),
        config.download_dir,
        config.delete_after
    );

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
            let Some(meta) = message::extract_file_meta(msg) else {
                continue;
            };

            // 去重：file_unique_id 相同即同一文件，跳过下载但仍按配置删消息。
            // 需求：同一文件重复转发只下一份（file_id 每次转发都变，不能用来判断）。
            let is_duplicate = seen.contains(&meta.file_unique_id);
            // 路径决策集中在 message::path_for_message，按来源分目录只改那一处。
            let save_path = message::path_for_message(
                &config.download_dir,
                msg,
                &meta.name,
                &meta.file_unique_id,
            );
            if is_duplicate {
                println!("跳过重复文件: {} (unique_id={})", meta.name, meta.file_unique_id);
            } else {
                match api::download_file(&client, &config.base, &meta.file_id, &save_path).await {
                    Ok(size) => {
                        println!("已下载: {:?} ({} 字节)", save_path, size);
                        // 下载成功后立即记录指纹；写失败只告警，不影响已下载的文件。
                        seen.insert(meta.file_unique_id.clone());
                        if let Err(err) = dedup::save_seen(&config.download_dir, &seen) {
                            eprintln!("保存去重记录失败: {}", err);
                        }
                    }
                    Err(err) => {
                        eprintln!("下载失败 (file_id={}): {}", meta.file_id, err);
                        continue;
                    }
                }
            }

            // 下载成功后按配置删除原消息；删除失败只告警，不影响后续消息处理。
            if config.delete_after {
                if let Err(err) =
                    api::delete_message(&client, &config.base, chat_id, message_id).await
                {
                    eprintln!("删除消息失败 (message_id={}): {}", message_id, err);
                }
            }
        }
    }
}
