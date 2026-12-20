// 大文件下载适配层：调用方只说"下载这个文件"，不关心底层走哪条通道。
// 需求意图：Bot API 有 20MB 下载上限，超过的文件取不到 file_path；但公开群的消息有 t.me 链接，
//          可交给外部下载器拉原文件。底层通道（Bot API / 公开链接 / 未来的 tgapi）会变，
//          业务层不应跟着改，故收敛到本模块单一入口。
// 设计约束（版本适配层）：
//   1. 通道按"信息量与可靠性"从高到低探测，命中即用，顺序写在 CHANNEL 注释里；
//   2. 命中打一次性日志 [large-file-source] channel=<name>，升级出问题时一眼看出走哪条路；
//   3. 拿不到不抛错、不编造默认值——返回 NeedsManual，由业务层决定降级动作；
//   4. 本层只负责"下载/给出下载线索",删除消息、去重记账等判定留在业务层。

mod curl;
mod download;
mod files;
mod health;
mod resolver;

#[cfg(test)]
mod tests;

pub use download::{download, DownloadOutcome};
pub use health::ResolverHealth;

// Bot API 下载通道复用同一套 .part 命名与提交校验/原子 rename 流程。
pub(crate) use files::{finish_download, part_file_size, part_path_for};

// 启动时按配置初始化下载并发闸门。
pub fn init_download_concurrency(concurrency: usize) {
    curl::init_curl_download_gate(concurrency);
}
