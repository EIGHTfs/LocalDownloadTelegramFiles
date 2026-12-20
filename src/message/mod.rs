// 消息解析与路径决策层：从 Telegram 消息里提取文件信息，并决定落盘路径。
// 需求：不同媒体类型字段结构不同；文件名可能含非法字符；未来要按转发来源分目录。
// 思路：解析与路径都收敛在这一层，扩展点集中在 path_for_message 一处，主循环不关心细节。

use crate::model::FileMeta;
use serde_json::Value;
use std::path::PathBuf;

// 消息里可能承载文件的字段。新增媒体类型时只需在这里加一项。
// 需求：文件可能挂在 document/video/audio/animation/voice/video_note/photo 下。
// 思路：识别逻辑集中在 extract_file_meta 一处，类型清单只在这里维护。
const FILE_KINDS: [&str; 7] = [
    "document",
    "video",
    "audio",
    "animation",
    "voice",
    "video_note",
    "photo",
];

// 无 file_name 时的默认后缀：Telegram 除 document 外，多数媒体节点不带 file_name。
// 为什么必须补：不补后缀时文件名是 "video_<uid>"/"animation_<uid>" 这种裸名，
// 在文件管理器里显示为"未知类型"，也无法按类型筛选/直接用播放器打开。
// 与 photo 当初补 .jpg 是同一类问题；这里把各媒体类型的后缀集中到一处，
// 避免以后新增类型又漏补（此前 video 就是漏的那一个）。
// document 不猜后缀：它本应自带 file_name，真缺失时保持裸名，不臆造扩展名。
fn fallback_extension(kind: &str) -> Option<&'static str> {
    match kind {
        "photo" => Some("jpg"),
        "video" | "animation" | "video_note" => Some("mp4"),
        "audio" => Some("mp3"),
        "voice" => Some("ogg"),
        _ => None,
    }
}

// 从一条消息里提取首个文件的元数据（file_id / file_unique_id / 文件名）。
// 需求：不同媒体类型结构不同，photo 是尺寸数组，取最后一个（最高分辨率）。
// 思路：按 FILE_KINDS 顺序找首个命中项；file_unique_id 缺失时用 file_id 兜底，
//       保证老消息或异常消息仍能处理（最坏情况只是去重能力下降）。
pub fn extract_file_meta(message: &Value) -> Option<FileMeta> {
    for &kind in FILE_KINDS.iter() {
        let Some(node) = message.get(kind) else { continue };
        let file_node = if kind == "photo" {
            node.as_array().and_then(|sizes| sizes.last())?
        } else {
            node
        };
        let file_id = file_node.get("file_id")?.as_str()?.to_string();
        let file_unique_id = file_node
            .get("file_unique_id")
            .and_then(Value::as_str)
            .unwrap_or(&file_id)
            .to_string();
        let name = file_node
            .get("file_name")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| {
                // Telegram 除 document 外多数媒体消息不带 file_name（photo/video/animation 等）。
                // 为什么必须补后缀：不补时文件名是 "video_<uid>" 裸名，文件管理器显示"未知类型"、
                // 也无法按类型筛选/直接用播放器打开。与 photo 当初补 .jpg 是同一类问题。
                // 集中到 fallback_extension 按类型映射，避免新增类型又漏补（video 曾漏补）。
                let short_uid = &file_unique_id[..file_unique_id.len().min(12)];
                match fallback_extension(kind) {
                    Some(ext) => format!("{}_{}.{}", kind, short_uid, ext),
                    None => format!("{}_{}", kind, short_uid),
                }
            });
        // Bot API 视角的文件大小：视频/文档节点里有 file_size，photo 没有。
        // 需求：客户端显示的压缩版大小可能远小于服务器端原文件，记录它以解释 too big。
        let file_size = file_node.get("file_size").and_then(Value::as_u64);
        return Some(FileMeta {
            file_id,
            file_unique_id,
            name,
            file_size,
        });
    }
    None
}

// 清洗单个目录组件值：把路径危险字符替换为下划线。
// 需求：群标题（title）与发送者显示名可能含 "/" 等字符，直接拼进目录会生成意外层级。
// 思路：在"取值处"清洗（source_chat / sender_info 返回值时），
//       这样模板里的 "/" 就是纯粹的目录分隔符，render 阶段无需再猜测清洗，逻辑清晰。
//       Telegram username 只含字母数字下划线（不含 /），但首名/群标题是任意显示名，必须清洗。
fn clean_component(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() { "unknown".to_string() } else { trimmed.to_string() }
}

// 从消息里提取"来源群"的标识（标题 + id），用于按来源群建子目录。
// 原理解释（Telegram Bot API 官方文档 Message 对象原文）：
//   "forward_origin: Optional. Information about the original message for forwarded messages."
//   MessageOriginChat: "The message was originally sent on behalf of a chat to a group chat."
//     —— 含 sender_chat（原始群）；type 为 "chat"。
//   MessageOriginChannel: 从频道转发，含 chat（频道）；type 为 "channel"。
//   MessageOriginHiddenUser: "the sender of the message decided to hide their identity" —— 取不到来源群。
// 需求：按"被转发的原始群"分类；转发者隐藏来源时无法取到，退回用当前中转群。
// 思路：优先取 forward_origin 里的群/频道，取不到再用消息所在的当前 chat。返回 (标题, id)。
// 当前消息所在群的公开 username（t.me/<username> 里的名字），没有则 None。
// 需求：大文件要拼 t.me 公开链接交给解析站；群名必须从消息自动获取，不能按群写死配置。
// 思路：取 message.chat.username（公开群/频道才有，私密群没有）；去掉可能带的前导 @。
pub fn chat_username(message: &Value) -> Option<String> {
    let username = message.get("chat")?.get("username")?.as_str()?.trim();
    if username.is_empty() {
        return None;
    }
    Some(username.trim_start_matches('@').to_string())
}

pub fn source_chat(message: &Value) -> (String, i64) {
    // 兜底：当前消息所在的群（中转群）。
    let fallback = message
        .get("chat")
        .map(|chat| {
            (
                chat.get("title").and_then(Value::as_str).map(clean_component).unwrap_or_else(|| "unknown".to_string()),
                chat.get("id").and_then(Value::as_i64).unwrap_or(0),
            )
        })
        .unwrap_or_else(|| ("unknown".to_string(), 0));

    let Some(origin) = message.get("forward_origin") else {
        return fallback;
    };
    let origin_type = origin.get("type").and_then(Value::as_str).unwrap_or("");

    // 官方定义：type="chat" 时 sender_chat 是原始群；type="channel" 时 chat 是原始频道。
    let source = match origin_type {
        "chat" => origin.get("sender_chat"),
        "channel" => origin.get("chat"),
        // hidden_user / user 无群信息，用兜底的中转群。
        _ => None,
    };
    if let Some(chat) = source {
        let title = chat.get("title").and_then(Value::as_str).map(clean_component).unwrap_or_else(|| "unknown".to_string());
        let id = chat.get("id").and_then(Value::as_i64).unwrap_or(0);
        if id != 0 {
            return (title, id);
        }
    }
    fallback
}

// 从消息里提取"发送者"的标识（数字 id + 显示名），供目录模板的 {sender_id}/{sender_name} 使用。
// 原理解释（Telegram Bot API 官方文档原文）：
//   MessageOriginUser: "The message was originally sent by a known user." —— 含 sender_user（User 对象，有 id/username/first_name）。
//   MessageOriginHiddenUser: "The message was originally sent by an unknown user." —— 只有 sender_user_name（字符串名，无 id）。
//   Message 的 from 字段：发送该消息的用户（本群直接发送、非转发时可用）。
// 需求：发送者用户名和 id 也要能配置进目录。
// 思路：优先级 = 转发来源的 sender_user > 隐藏转发的 sender_user_name > 本群 from；
//       返回 (id, name)，id 为 0 表示未知（隐藏转发），name 缺失时用 "unknown"。
pub fn sender_info(message: &Value) -> (i64, String) {
    // 优先：转发的原始发送者。
    if let Some(origin) = message.get("forward_origin") {
        let origin_type = origin.get("type").and_then(Value::as_str).unwrap_or("");
        if origin_type == "user" {
            if let Some(user) = origin.get("sender_user") {
                return user_identity(user);
            }
        }
        if origin_type == "hidden_user" {
            // 官方只给名字，没有 id。
            let name = clean_component(
                origin
                    .get("sender_user_name")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown"),
            );
            return (0, name);
        }
    }
    // 兜底：本群直接发送时的 from 字段。
    if let Some(user) = message.get("from") {
        return user_identity(user);
    }
    (0, "unknown".to_string())
}

// 从 User 对象里取 (id, 显示名)。显示名优先 username，其次 first_name + last_name。
// 思路：username 稳定且无空格；没有 username 时用名拼接，避免空名。
fn user_identity(user: &Value) -> (i64, String) {
    let id = user.get("id").and_then(Value::as_i64).unwrap_or(0);
    let name = if let Some(username) = user.get("username").and_then(Value::as_str) {
        clean_component(username)
    } else {
        let first = user.get("first_name").and_then(Value::as_str).unwrap_or("");
        let last = user.get("last_name").and_then(Value::as_str).unwrap_or("");
        let joined = if last.is_empty() {
            first.to_string()
        } else {
            format!("{} {}", first, last)
        };
        clean_component(&joined)
    };
    (id, name)
}

// 按模板生成来源子目录名，替换 {name} / {id} / {sender_id} / {sender_name} 占位符并清洗。
// 需求：用户可自定义格式，如 "[群名]-[id]/[{发送者id}]{发送者用户名}"。
// 思路：所有值在取值处已由 clean_component 清洗干净，这里只做纯占位符替换；
//       模板里的 "/" 是用户显式写的目录分隔符，原样保留，不再二次清洗。
pub fn render_source_dir(
    template: &str,
    title: &str,
    id: i64,
    sender_id: i64,
    sender_name: &str,
) -> String {
    let filled = template
        .replace("{name}", title)
        .replace("{id}", &id.to_string())
        .replace("{sender_id}", &sender_id.to_string())
        .replace("{sender_name}", sender_name);
    let trimmed = filled.trim();
    if trimmed.is_empty() {
        format!("chat_{}", id)
    } else {
        trimmed.to_string()
    }
}

// 计算文件落盘路径：默认直接用 Telegram 原始文件名（清洗后），不加时间戳前缀。
// 需求：用户要看到和 Telegram 里一致的文件名；时间戳前缀破坏可读性。
// 思路：同一文件已由 file_unique_id 去重，正常不会重复；仅当"目标名已存在但是另一个文件"时，
//       才用 file_unique_id 短后缀区分，避免不同内容的文件互相覆盖（这种兜底只对冲突文件生效）。
// 分组：group_by_source 打开时，先拼一层来源群子目录（由 render_source_dir 生成）再放文件。
pub fn path_for_message(
    download_dir: &PathBuf,
    message: &Value,
    raw_name: &str,
    file_unique_id: &str,
    group_by_source: bool,
    dir_template: &str,
    occupied_paths: &[String],
) -> PathBuf {
    let safe_name = sanitize_filename(raw_name);
    let base_name = if safe_name.is_empty() {
        format!("unnamed_{}", &file_unique_id[..file_unique_id.len().min(12)])
    } else {
        safe_name
    };

    // 分组目录：按来源群拼一层子目录，文件落在其内。
    // 需求：不同群的文件分开存放；目录名格式由配置模板决定。
    // 思路：先算出基础落点（根目录或来源子目录），再做同名冲突检查。
    let target_dir = if group_by_source {
        let (title, id) = source_chat(message);
        let (sender_id, sender_name) = sender_info(message);
        let subdir = render_source_dir(dir_template, &title, id, sender_id, &sender_name);
        let dir = download_dir.join(subdir);
        // 目录不存在才创建；已存在时忽略错误（并发下另一个消息可能刚建过）。
        if !dir.exists() {
            let _ = std::fs::create_dir_all(&dir);
        }
        dir
    } else {
        download_dir.clone()
    };

    let direct = target_dir.join(&base_name);
    // 目标不存在且未被其它任务占用才用原名。
    // 需求：并发下载两个不同 uid 的同名文件时，两者都在落盘前走到这里，
    //       只看 direct.exists() 会都拿到原名、共用同一个 .part 互相覆盖。
    //       已登记在 coordinator pending 里的 save_path 也算"占用"。
    let direct_key = direct.to_string_lossy().to_string();
    if !direct.exists() && !occupied_paths.iter().any(|path| path == &direct_key) {
        return direct;
    }
    // 提取主文件名与扩展名，在中间插入指纹后缀，如 BAmod重置.rar -> BAmod重置_<uid>.rar。
    let path = std::path::Path::new(&base_name);
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or(&base_name);
    let ext = path.extension().and_then(|e| e.to_str());
    let suffix = &file_unique_id[..file_unique_id.len().min(8)];
    let conflict_name = match ext {
        Some(extension) => format!("{}_{}.{}", stem, suffix, extension),
        None => format!("{}_{}", stem, suffix),
    };
    target_dir.join(conflict_name)
}

// 清洗文件名：替换路径分隔符、控制字符与危险字符，防止逃出下载目录或产生非法文件名。
// 思路：Telegram 原始文件名可能含 "/"，直接 join 会改变目录结构，必须过滤。
fn sanitize_filename(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    cleaned.trim().to_string()
}

// 内联单元测试：只保留需要访问私有函数的用例。
// 需求：clean_component 是私有清洗函数，集成测试（tests/）无法直接访问，故在此内联覆盖。
// 其余通过 pub 函数即可验证的用例已迁移到 tests/message.rs 独立文件。
#[cfg(test)]
mod tests {
    use super::*;

    // 危险字符替换为下划线；纯空白归一为 unknown，防止逃出目录或空目录名。
    #[test]
    fn clean_component_replaces_dangerous_chars_and_empty() {
        assert_eq!(clean_component("a/b\\c:d*e?f\"g<h>i|j"), "a_b_c_d_e_f_g_h_i_j");
        assert_eq!(clean_component("   "), "unknown");
    }
}

// 消息解析与文本处理：各子模块此前平铺在 src/ 顶层，收进本目录按职责分组。
// 用 pub use 再导出，保持外部路径可用。
pub mod error_policy;
pub mod model;
pub mod redact;

pub use error_policy::*;
pub use redact::*;

