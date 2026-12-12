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
                format!("{}_{}", kind, &file_unique_id[..file_unique_id.len().min(12)])
            });
        return Some(FileMeta {
            file_id,
            file_unique_id,
            name,
        });
    }
    None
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
pub fn source_chat(message: &Value) -> (String, i64) {
    // 兜底：当前消息所在的群（中转群）。
    let fallback = message
        .get("chat")
        .map(|chat| {
            (
                chat.get("title").and_then(Value::as_str).unwrap_or("unknown").to_string(),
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
        let title = chat.get("title").and_then(Value::as_str).unwrap_or("unknown").to_string();
        let id = chat.get("id").and_then(Value::as_i64).unwrap_or(0);
        if id != 0 {
            return (title, id);
        }
    }
    fallback
}

// 按模板生成来源子目录名，替换 {name} / {id} 占位符并清洗成安全目录名。
// 需求：用户可自定义格式，如 "[群名]-[id]" 或 "(id)群名"。
// 思路：先替换占位符再统一清洗路径危险字符，避免群标题里的斜杠逃出下载目录。
pub fn render_source_dir(template: &str, title: &str, id: i64) -> String {
    let filled = template
        .replace("{name}", title)
        .replace("{id}", &id.to_string());
    let cleaned: String = filled
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let trimmed = cleaned.trim();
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
        let subdir = render_source_dir(dir_template, &title, id);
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
    // 目标不存在就直接沿用原名；已存在（例如历史遗留的同名文件）才加指纹后缀区分。
    if !direct.exists() {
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
