// 一次性迁移脚本（手动执行，跑完即弃）：把旧 state.json 的分节格式 + 隐式状态，
// 迁移成 C3/C4 的"前缀 key + 显式 state tag"格式。
// 用法：
//   cargo run --bin migrate_state -- <download_dir> --dry-run   # 只出对照报告，不写盘
//   cargo run --bin migrate_state -- <download_dir> --apply     # 备份 .bak 后原子写
// 需求：迁移正确性 = 数据不丢，故 dry-run 默认、显式 --apply 才写、写前备份、原子 rename。

use local_download_telegram_files::dedup::TaskState;
use local_download_telegram_files::storage;
use serde_json::{json, Map, Value};
use std::path::PathBuf;

// 分节 → 新前缀 key 映射（C4）。
const SECTION_TO_KEY: &[(&str, &str)] = &[
    ("tasks", storage::KEY_TASKS),
    ("inbox", storage::KEY_INBOX),
    ("dedup", storage::KEY_DEDUP),
    ("switches", storage::KEY_SWITCHES),
    ("pending_deletes", storage::KEY_DELETES),
];

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(1).map(PathBuf::from).unwrap_or_else(|| {
        eprintln!("用法: migrate_state <download_dir> --dry-run|--apply");
        std::process::exit(2);
    });
    let apply = args.iter().any(|a| a == "--apply");
    let path = storage::state_path_for(&dir);
    let raw: String = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) => {
            eprintln!("读取 state.json 失败: {err}");
            std::process::exit(1);
        }
    };
    let mut root: Map<String, Value> = match serde_json::from_str(&raw) {
        Ok(Value::Object(map)) => map,
        _ => {
            eprintln!("state.json 不是合法 JSON 对象，放弃迁移");
            std::process::exit(1);
        }
    };

    // 已经是新格式（有 task:items）→ 拒绝重复迁移，避免二次转换破坏显式状态。
    if root.contains_key(storage::KEY_TASKS) {
        eprintln!("检测到新格式 key（task:items）已存在，无需迁移（或已迁移过）");
        std::process::exit(1);
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    // 迁移 tasks 分节：done 字符串→{"state":"done"}；downloading→显式 state；direct_link 保留。
    let mut done_count = 0usize;
    let mut pending_count = 0usize;
    let mut link_count = 0usize;
    let mut unknown = Vec::new();
    if let Some(Value::Object(tasks)) = root.get("tasks") {
        let mut migrated = Map::new();
        for (uid, val) in tasks {
            if let Value::String(tag) = val {
                if tag == "done" {
                    migrated.insert(uid.clone(), json!({"state": "done"}));
                    done_count += 1;
                    continue;
                }
            }
            if let Some(state) = TaskState::from_legacy(val, now) {
                // 显式任务状态：把 state 序列化进对象，保留原有字段。
                let mut obj = val.as_object().cloned().unwrap_or_default();
                obj.remove("status");
                obj.insert("state".to_string(), serde_json::to_value(&state).unwrap()["state"].clone());
                // RetryWait 需要 at 字段（from_legacy 已从 retry_at 推出，这里补 at）。
                if let TaskState::RetryWait { at } = state {
                    obj.insert("at".to_string(), json!(at));
                }
                migrated.insert(uid.clone(), Value::Object(obj));
                pending_count += 1;
            } else if val.get("status").and_then(Value::as_str) == Some("direct_link") {
                // 直链缓存：只把 status 改名为 state，其它字段原样。
                let mut obj = val.as_object().cloned().unwrap_or_default();
                if let Some(status) = obj.remove("status") {
                    obj.insert("state".to_string(), status);
                }
                migrated.insert(uid.clone(), Value::Object(obj));
                link_count += 1;
            } else {
                unknown.push(uid.clone());
            }
        }
        root.insert(storage::KEY_TASKS.to_string(), Value::Object(migrated));
    }

    // 其它分节：整块搬到新 key（内部结构不变）。
    for (old, new) in SECTION_TO_KEY {
        if *old == "tasks" { continue; }
        if let Some(value) = root.remove(*old) {
            root.insert((*new).to_string(), value);
        }
    }
    // 删除旧 tasks 分节。
    root.remove("tasks");

    println!("迁移对照: done={done_count} pending={pending_count} direct_link={link_count} 未知跳过={}", unknown.len());
    if !unknown.is_empty() {
        println!("未知格式 uid（已跳过，未写入新状态）: {:?}", unknown);
    }
    println!("新 key: {:?}", root.keys().collect::<Vec<_>>());

    if !apply {
        println!("[dry-run] 未写盘。确认无误后加 --apply 执行。");
        return;
    }

    // 备份 + 原子写。
    let backup = path.with_extension(format!("json.bak-migrate-{}", now));
    std::fs::copy(&path, &backup).unwrap_or_else(|err| {
        eprintln!("备份失败: {err}");
        std::process::exit(1);
    });
    println!("已备份: {}", backup.display());

    let tmp = path.with_extension("json.migrating");
    let out = serde_json::to_string_pretty(&Value::Object(root)).unwrap();
    std::fs::write(&tmp, out).unwrap_or_else(|err| {
        eprintln!("写临时文件失败: {err}");
        std::process::exit(1);
    });
    std::fs::rename(&tmp, &path).unwrap_or_else(|err| {
        eprintln!("原子替换失败: {err}");
        std::process::exit(1);
    });
    println!("[apply] 迁移完成: {}", path.display());
}
