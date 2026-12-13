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
use anyhow::Result as AnyResult;
use std::path::Path;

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

// 统一下载入口。
// 需求：小文件直接下，大文件给出可手动下载的线索；调用方不关心走哪条通道。
// 通道探测顺序（信息量从高到低）：
//   1. bot_api   —— 直接 getFile + 下载，最快；文件大小在 20MB 内时走这条
//   2. public_link —— Bot API 失败（典型 file is too big）且配置公开 username，
//                    返回 t.me/<username>/<message_id> 供外部下载器使用
// 思路：逐通道尝试，失败继续下一个；全部拿不到时返回 NeedsManual{url:None}，不抛错给业务层。
pub async fn download(
    client: &reqwest::Client,
    api_base: &str,
    file_id: &str,
    message_id: i64,
    public_username: &str,
    save_path: &Path,
) -> AnyResult<DownloadOutcome> {
    // 通道 1：Bot API 直下。
    // 思路：命中即返回；失败（大文件/网络抖动）不在此处定性，交给后续通道兜底。
    match api::download_file(client, api_base, file_id, save_path).await {
        Ok(size) => {
            println!("[large-file-source] channel=bot_api");
            return Ok(DownloadOutcome::Downloaded(size));
        }
        Err(err) => {
            // 通道 2：公开消息链接。仅当配置了 username 才能拼出可手动下载的链接。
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
}
