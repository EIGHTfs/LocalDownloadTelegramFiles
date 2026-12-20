// 集成测试：消息解析与路径决策的公开 API。
// 运行环境：cargo test（无需网络、无需 Telegram 凭证、无需读 .env）。
// 用法：bash build.sh test（与构建共用工具链探测）。
// 约定：fixture 全部用 serde_json::json! 自包含构造；涉及磁盘的测试用临时目录并清理，不污染真实数据。
// 说明：需要访问私有函数的用例（clean_component）留在 src/message.rs 内联测试。

use local_download_telegram_files::message::{
    extract_file_meta, path_for_message, render_source_dir, sender_info, source_chat,
};
use serde_json::{json, Value};
use std::path::PathBuf;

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
    let path = path_for_message(&root, &document_message("mod.zip", "U"), "mod.zip", "U", false, "{name}", &[]);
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
    let path = path_for_message(&root, &msg, "mod.zip", "U", true, "{name}-{id}", &[]);
    assert_eq!(path, root.join("源群--200").join("mod.zip"));
    assert!(path.parent().unwrap().is_dir(), "来源子目录应被创建");
    std::fs::remove_dir_all(root).unwrap();
}

// 文件名含斜杠时清洗，不逃出下载目录。
#[test]
fn path_for_message_sanitizes_file_name() {
    let root = temp_root("sanitize");
    let path = path_for_message(&root, &document_message("a/b.zip", "U"), "a/b.zip", "U", false, "{name}", &[]);
    assert_eq!(path, root.join("a_b.zip"));
    std::fs::remove_dir_all(root).unwrap();
}

// 目标文件已存在时加 unique_id 短后缀，避免不同内容互相覆盖。
#[test]
fn path_for_message_conflict_gets_unique_suffix() {
    let root = temp_root("conflict");
    std::fs::write(root.join("mod.zip"), b"old").unwrap();
    let path = path_for_message(&root, &document_message("mod.zip", "UID12345678"), "mod.zip", "UID12345678", false, "{name}", &[]);
    assert_eq!(path, root.join("mod_UID12345.zip"));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn path_for_message_avoids_occupied_path_from_other_task() {
    let root = temp_root("occupied");
    let occupied = vec![root.join("mod.zip").to_string_lossy().to_string()];
    // 目标磁盘上还不存在，但已被另一个任务的 pending 占用 → 必须加 uid 后缀。
    let path = path_for_message(
        &root,
        &document_message("mod.zip", "UID12345678"),
        "mod.zip",
        "UID12345678",
        false,
        "{name}",
        &occupied,
    );
    assert_eq!(path.file_name().unwrap().to_str().unwrap(), "mod_UID12345.zip");
}

#[test]
fn photo_fallback_name_has_jpg_extension() {
    let msg = serde_json::json!({
        "photo": [{"file_id": "F", "file_unique_id": "AQADQtIxGxiCAAFX", "file_size": 100}],
        "chat": {"id": -100, "title": "群"}
    });
    let meta = extract_file_meta(&msg).unwrap();
    assert_eq!(meta.name, "photo_AQADQtIxGxiC.jpg");
}


// 视频/动画/语音等无 file_name 时也要补后缀（与 photo 同一类问题，此前 video 漏补）。
#[test]
fn media_fallback_names_have_extensions() {
    let uid = "AQADTR4AAs2xABcdefgh";
    let cases: Vec<(&str, &str, &str)> = vec![
        ("video", "video_AQADTR4AAs2x.mp4", "mp4"),
        ("animation", "animation_AQADTR4AAs2x.mp4", "mp4"),
        ("video_note", "video_note_AQADTR4AAs2x.mp4", "mp4"),
        ("audio", "audio_AQADTR4AAs2x.mp3", "mp3"),
        ("voice", "voice_AQADTR4AAs2x.ogg", "ogg"),
    ];
    for (kind, expected, _ext) in cases {
        let msg = serde_json::json!({
            kind: {"file_id": "F", "file_unique_id": uid, "file_size": 100},
            "chat": {"id": -100, "title": "群"}
        });
        let meta = extract_file_meta(&msg).unwrap();
        assert_eq!(meta.name, expected, "{} 应有正确后缀", kind);
    }
}

// document 本应自带 file_name；真缺失时保持裸名，不臆造扩展名。
#[test]
fn document_without_file_name_keeps_bare_name() {
    let msg = serde_json::json!({
        "document": {"file_id": "F", "file_unique_id": "AQADTR4AAs2xABcdefgh", "file_size": 100},
        "chat": {"id": -100, "title": "群"}
    });
    let meta = extract_file_meta(&msg).unwrap();
    assert_eq!(meta.name, "document_AQADTR4AAs2x");
}
