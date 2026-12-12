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

// 计算文件落盘路径：默认直接用 Telegram 原始文件名（清洗后），不加时间戳前缀。
// 需求：用户要看到和 Telegram 里一致的文件名；时间戳前缀破坏可读性。
// 思路：同一文件已由 file_unique_id 去重，正常不会重复；仅当"目标名已存在但是另一个文件"时，
//       才用 file_unique_id 短后缀区分，避免不同内容的文件互相覆盖（这种兜底只对冲突文件生效）。
// 扩展点：GROUP_BY_SOURCE 打开后，可在这里读取 message 的 forward_from / forward_chat 拼一层来源子目录。
pub fn path_for_message(
    download_dir: &PathBuf,
    _message: &Value,
    raw_name: &str,
    file_unique_id: &str,
) -> PathBuf {
    let safe_name = sanitize_filename(raw_name);
    let base_name = if safe_name.is_empty() {
        format!("unnamed_{}", &file_unique_id[..file_unique_id.len().min(12)])
    } else {
        safe_name
    };
    let direct = download_dir.join(&base_name);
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
    download_dir.join(conflict_name)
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
