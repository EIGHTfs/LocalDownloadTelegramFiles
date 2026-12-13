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

// ============================================================
// 单元测试：覆盖消息解析与路径决策的纯逻辑。
// 运行环境：cargo test（无需网络、无需 Telegram 凭证、无需读 .env）。
// 用法：先 bash build.sh 配好工具链，再 cargo test（或 cargo test --offline）。
// 约定：fixture 全部用 json! 自包含构造；涉及磁盘的测试用临时目录并在结束时清理。
// ============================================================
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // 造一条带 document 的消息，供多个测试复用。
    // 用固定样本值而非读配置：样本变名字不影响被测逻辑，测的是解析而非配置。
    fn document_message(file_name: &str, unique_id: &str) -> Value {
        json!({
            "message_id": 7,
            "chat": { "id": -100123, "title": "测试中转群" },
            "document": {
                "file_id": "FID_abc123",
                "file_unique_id": unique_id,
                "file_name": file_name
            }
        })
    }

    // 建独立临时目录；tag 区分不同测试，避免并行测试互相污染。
    // 路径由系统临时目录 + 进程 id 派生，不硬编码绝对路径。
    fn temp_root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("tg-dl-bot-test-{}-{}", std::process::id(), tag));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    // document 消息的 file_id / unique_id / 文件名三项都能提取。
    #[test]
    fn extract_document_returns_all_fields() {
        let meta = extract_file_meta(&document_message("mod.zip", "UID123")).expect("应能提取");
        assert_eq!(meta.file_id, "FID_abc123");
        assert_eq!(meta.file_unique_id, "UID123");
        assert_eq!(meta.name, "mod.zip");
    }

    // photo 是尺寸数组，取最后一个（最高分辨率），不是第一个。
    #[test]
    fn extract_photo_takes_last_size() {
        let msg = json!({ "photo": [
            { "file_id": "small", "file_unique_id": "u1" },
            { "file_id": "large", "file_unique_id": "u2" }
        ]});
        let meta = extract_file_meta(&msg).expect("photo 应能提取");
        assert_eq!(meta.file_id, "large");
        assert_eq!(meta.file_unique_id, "u2");
    }

    // 缺 file_unique_id 用 file_id 兜底，保证去重键不为空。
    #[test]
    fn extract_falls_back_unique_id_to_file_id() {
        let msg = json!({ "video": { "file_id": "VID1", "file_name": "a.mp4" } });
        let meta = extract_file_meta(&msg).unwrap();
        assert_eq!(meta.file_unique_id, "VID1");
    }

    // 缺 file_name 时用媒体类型 + unique_id 前缀生成名字，避免落盘名为空。
    #[test]
    fn extract_falls_back_name_from_kind_and_uid() {
        let msg = json!({ "document": { "file_id": "F", "file_unique_id": "UNIQUE123456" } });
        let meta = extract_file_meta(&msg).unwrap();
        assert_eq!(meta.name, "document_UNIQUE123456");
    }

    // 没有文件字段返回 None，主循环据此跳过非文件消息。
    #[test]
    fn extract_no_file_returns_none() {
        assert!(extract_file_meta(&json!({ "text": "hello" })).is_none());
    }

    // 危险字符替换为下划线；纯空白归一为 unknown，防止逃出目录或空目录名。
    #[test]
    fn clean_component_replaces_dangerous_chars_and_empty() {
        assert_eq!(clean_component("a/b\\c:d*e?f\"g<h>i|j"), "a_b_c_d_e_f_g_h_i_j");
        assert_eq!(clean_component("   "), "unknown");
    }

    // forward_origin.type=chat 时优先取 sender_chat（原始群），不用中转群。
    #[test]
    fn source_chat_prefers_origin_chat() {
        let msg = json!({
            "chat": { "id": -100, "title": "中转群" },
            "forward_origin": { "type": "chat", "sender_chat": { "id": -200, "title": "原始群" } }
        });
        assert_eq!(source_chat(&msg), ("原始群".to_string(), -200));
    }

    // type=channel 时取 chat（频道）。
    #[test]
    fn source_chat_prefers_origin_channel() {
        let msg = json!({
            "chat": { "id": -100, "title": "中转群" },
            "forward_origin": { "type": "channel", "chat": { "id": -300, "title": "频道A" } }
        });
        assert_eq!(source_chat(&msg), ("频道A".to_string(), -300));
    }

    // 隐藏来源拿不到原群，退回当前中转群（官方字段限制的预期行为）。
    #[test]
    fn source_chat_hidden_user_falls_back_to_current_chat() {
        let msg = json!({
            "chat": { "id": -100, "title": "中转群" },
            "forward_origin": { "type": "hidden_user", "sender_user_name": "匿名" }
        });
        assert_eq!(source_chat(&msg), ("中转群".to_string(), -100));
    }

    // 无 forward_origin 时用当前 chat。
    #[test]
    fn source_chat_no_origin_uses_current_chat() {
        let msg = json!({ "chat": { "id": -100, "title": "中转群" } });
        assert_eq!(source_chat(&msg), ("中转群".to_string(), -100));
    }

    // 群标题本身含斜杠时清洗，避免目录层级被意外改变。
    #[test]
    fn source_chat_cleans_title() {
        let msg = json!({ "chat": { "id": -100, "title": "中转/群" } });
        assert_eq!(source_chat(&msg).0, "中转_群");
    }

    // 转发来源的 sender_user 优先于本群 from。
    #[test]
    fn sender_info_prefers_origin_user() {
        let msg = json!({
            "from": { "id": 1, "username": "fromuser" },
            "forward_origin": { "type": "user", "sender_user": { "id": 2, "username": "originuser" } }
        });
        assert_eq!(sender_info(&msg), (2, "originuser".to_string()));
    }

    // 隐藏转发只有名字没有 id，id 记为 0，不编造。
    #[test]
    fn sender_info_hidden_user_has_no_id() {
        let msg = json!({ "forward_origin": { "type": "hidden_user", "sender_user_name": "神秘人" } });
        assert_eq!(sender_info(&msg), (0, "神秘人".to_string()));
    }

    // 无转发来源时用 message.from，没有 username 则 first + last 拼接。
    #[test]
    fn sender_info_falls_back_to_message_from() {
        let msg = json!({ "from": { "id": 5, "first_name": "张", "last_name": "三" } });
        assert_eq!(sender_info(&msg), (5, "张 三".to_string()));
    }

    // username 稳定无空格，优先于 first_name。
    #[test]
    fn user_identity_username_takes_priority() {
        let msg = json!({ "from": { "id": 9, "username": "nick", "first_name": "真名" } });
        assert_eq!(sender_info(&msg), (9, "nick".to_string()));
    }

    // 四个占位符全部替换，模板里的 / 原样保留为多级目录。
    #[test]
    fn render_source_dir_replaces_all_placeholders() {
        let out = render_source_dir("{name}-{id}/[{sender_id}]{sender_name}", "群", -100, 42, "Alex");
        assert_eq!(out, "群--100/[42]Alex");
    }

    // 模板多级分隔符不被值清洗影响（值已在取值处清洗）。
    #[test]
    fn render_source_dir_keeps_template_separator() {
        let out = render_source_dir("a/b/{name}", "群", -1, 0, "x");
        assert_eq!(out, "a/b/群");
    }

    // 空模板兜底为 chat_<id>，不产生空目录名。
    #[test]
    fn render_source_dir_empty_uses_chat_id() {
        assert_eq!(render_source_dir("   ", "群", -777, 0, "x"), "chat_-777");
    }

    // 不分组时平铺到下载根目录，文件名保持原名。
    #[test]
    fn path_for_message_without_grouping_is_flat() {
        let root = temp_root("flat");
        let path = path_for_message(&root, &document_message("mod.zip", "U"), "mod.zip", "U", false, "{name}");
        assert_eq!(path, root.join("mod.zip"));
        std::fs::remove_dir_all(root).unwrap();
    }

    // 分组时按来源群建子目录并创建它（来源取 forward_origin.sender_chat）。
    #[test]
    fn path_for_message_with_grouping_creates_source_subdir() {
        let root = temp_root("group");
        let msg = json!({
            "chat": { "id": -100, "title": "中转群" },
            "forward_origin": { "type": "chat", "sender_chat": { "id": -200, "title": "源群" } },
            "document": { "file_id": "F", "file_unique_id": "U", "file_name": "mod.zip" }
        });
        let path = path_for_message(&root, &msg, "mod.zip", "U", true, "{name}-{id}");
        assert_eq!(path, root.join("源群--200").join("mod.zip"));
        assert!(path.parent().unwrap().is_dir(), "来源子目录应被创建");
        std::fs::remove_dir_all(root).unwrap();
    }

    // 文件名含斜杠时清洗，不逃出下载目录。
    #[test]
    fn path_for_message_sanitizes_file_name() {
        let root = temp_root("sanitize");
        let path = path_for_message(&root, &document_message("a/b.zip", "U"), "a/b.zip", "U", false, "{name}");
        assert_eq!(path, root.join("a_b.zip"));
        std::fs::remove_dir_all(root).unwrap();
    }

    // 目标文件已存在时加 unique_id 短后缀，避免不同内容互相覆盖。
    #[test]
    fn path_for_message_conflict_gets_unique_suffix() {
        let root = temp_root("conflict");
        std::fs::write(root.join("mod.zip"), b"old").unwrap();
        let path = path_for_message(&root, &document_message("mod.zip", "UID12345678"), "mod.zip", "UID12345678", false, "{name}");
        assert_eq!(path, root.join("mod_UID12345.zip"));
        std::fs::remove_dir_all(root).unwrap();
    }
}
