// 去重存储 DedupStore 单测：默认关、auto 开关往返、pending 记录重启保留、
// 坏文件容错、手动清理 take_pending 的"取走并清空"语义。
// 需求：/dedup 的准确性全靠这份存储，测试钉死行为防止误删或状态丢失。

use local_download_telegram_files::dedup_store::{DedupStore, PendingDedup};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_config_dir() -> PathBuf {
    let unique = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tg-dl-dedup-store-test-{}-{}",
        std::process::id(),
        unique
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("创建测试目录失败");
    dir
}

#[test]
fn auto_is_off_by_default() {
    let dir = temp_config_dir();
    let store = DedupStore::new(&dir);
    store.load().expect("load 空目录应成功");
    assert!(!store.is_auto(-100123), "未配置的群自动去重必须默认关");
}

#[test]
fn auto_switch_round_trip() {
    let dir = temp_config_dir();
    let store = DedupStore::new(&dir);
    store.load().expect("load 应成功");
    store.set_auto(-100123, true).expect("set auto on 应成功");
    assert!(store.is_auto(-100123));
    assert!(!store.is_auto(-100456), "另一个群仍默认关");

    let reloaded = DedupStore::new(&dir);
    reloaded.load().expect("reload 应成功");
    assert!(reloaded.is_auto(-100123), "重启后 auto on 应保留");

    reloaded.set_auto(-100123, false).expect("set auto off 应成功");
    let reloaded2 = DedupStore::new(&dir);
    reloaded2.load().expect("reload 应成功");
    assert!(!reloaded2.is_auto(-100123), "重启后 auto off 应保留");
}

#[test]
fn pending_survives_reload_and_take_clears() {
    let dir = temp_config_dir();
    let store = DedupStore::new(&dir);
    store.load().expect("load 应成功");
    store.add_pending(PendingDedup {
        chat_id: -100123,
        dup_message_id: 11,
        reply_message_id: 12,
    }).expect("add_pending 应成功");
    store.add_pending(PendingDedup {
        chat_id: -100456,
        dup_message_id: 21,
        reply_message_id: 22,
    }).expect("add_pending 应成功");

    let reloaded = DedupStore::new(&dir);
    reloaded.load().expect("reload 应成功");
    let mine = reloaded.take_pending(-100123).expect("take_pending 应成功");
    assert_eq!(mine.len(), 1, "只应取到本群的待清理记录");
    assert_eq!(mine[0].dup_message_id, 11);
    assert_eq!(mine[0].reply_message_id, 12);

    // 取走后清空：再取应为空。
    let again = reloaded.take_pending(-100123).expect("二次 take 应成功");
    assert!(again.is_empty(), "取走后应清空");
    // 另一个群的记录不受影响。
    let other = DedupStore::new(&dir);
    other.load().expect("reload 应成功");
    let others = other.take_pending(-100456).expect("take 另一群应成功");
    assert_eq!(others.len(), 1, "另一群记录应保留");
    assert_eq!(others[0].dup_message_id, 21);
}

#[test]
fn broken_file_is_tolerated_as_empty() {
    let dir = temp_config_dir();
    let path = dir.join("dedup.json");
    fs::write(&path, "{ broken json").expect("写坏文件失败");
    let store = DedupStore::new(&dir);
    store.load().expect("坏文件不应让 load 失败");
    assert!(!store.is_auto(-100123), "坏文件应按空态（默认关）处理");
    assert!(store.take_pending(-100123).expect("take 应成功").is_empty());

    fs::write(&path, "[]").expect("写数组失败");
    let store = DedupStore::new(&dir);
    store.load().expect("非对象文件不应让 load 失败");
    assert!(!store.is_auto(-100123));
}

#[test]
fn atomic_write_leaves_valid_json() {
    let dir = temp_config_dir();
    let store = DedupStore::new(&dir);
    store.load().expect("load 应成功");
    store.set_auto(-100123, true).expect("set 应成功");
    store.add_pending(PendingDedup {
        chat_id: -100123,
        dup_message_id: 31,
        reply_message_id: 32,
    }).expect("add 应成功");

    let raw = fs::read_to_string(store.path()).expect("文件应存在");
    let parsed: serde_json::Value = serde_json::from_str(&raw).expect("落盘应是合法 JSON");
    let section = parsed.get("state:dedup").expect("状态文件应有 dedup 分节");
    assert_eq!(section.get("auto").and_then(|a| a.get("-100123")).and_then(|v| v.as_bool()), Some(true));
    let pending = section.get("pending").and_then(|v| v.as_array()).expect("pending 应是数组");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].get("dup_message_id").and_then(|v| v.as_i64()), Some(31));
}
