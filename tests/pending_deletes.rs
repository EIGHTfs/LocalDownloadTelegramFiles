// 状态回复待删清单的集成测试：覆盖读写往返、过期过滤、坏文件容错与原子写。
// 需求意图：这份清单决定 bot 重启后哪些状态回复还会被销毁，行为错误会造成群里残留消息；
//           用独立临时目录隔离用例，避免污染运行时的 config/pending_deletes.json。

use local_download_telegram_files::pending_deletes::{
    now_unix_secs, PendingDelete, PendingDeleteStore,
};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

// 每个用例独立临时目录，避免并发跑测试时互相干扰。
static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_config_dir() -> PathBuf {
    let unique = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tg-dl-pending-deletes-test-{}-{}",
        std::process::id(),
        unique
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("创建测试目录失败");
    dir
}

fn entry(chat_id: i64, message_id: i64, delete_at: i64) -> PendingDelete {
    PendingDelete {
        chat_id,
        message_id,
        delete_at,
    }
}

#[test]
fn missing_file_loads_empty() {
    let dir = temp_config_dir();
    let store = PendingDeleteStore::new(&dir);
    let loaded = store.load().expect("空目录 load 应成功");
    assert!(loaded.is_empty(), "文件不存在时应按空表处理");
    assert!(store.list().is_empty());
}

#[test]
fn add_remove_and_reload_round_trip() {
    let dir = temp_config_dir();
    let store = PendingDeleteStore::new(&dir);
    let future = now_unix_secs() + 30;
    store
        .add(entry(-100123, 11, future))
        .expect("add 应原子落盘");
    store
        .add(entry(-100456, 22, future + 10))
        .expect("add 应原子落盘");

    // 重建 store 模拟进程重启：未到期条目必须从磁盘恢复。
    let reloaded = PendingDeleteStore::new(&dir);
    let restored = reloaded.load().expect("reload 应成功");
    assert_eq!(restored.len(), 2, "两条未到期记录都应恢复");

    reloaded.remove(-100123, 11).expect("remove 应成功");
    let after_remove = PendingDeleteStore::new(&dir);
    let restored = after_remove.load().expect("再次 reload 应成功");
    assert_eq!(restored.len(), 1, "移除后重启不应恢复该条");
    assert_eq!(restored[0].message_id, 22);
}

#[test]
fn expired_entries_are_filtered_on_load() {
    let dir = temp_config_dir();
    let store = PendingDeleteStore::new(&dir);
    let now = now_unix_secs();
    store.add(entry(-100123, 11, now - 1)).expect("写过期条目");
    store.add(entry(-100123, 22, now)).expect("写刚好到期的条目");
    store.add(entry(-100123, 33, now + 30)).expect("写未到期条目");

    let reloaded = PendingDeleteStore::new(&dir);
    let restored = reloaded.load().expect("reload 应成功");
    assert_eq!(restored.len(), 1, "delete_at <= now 的条目应被过滤");
    assert_eq!(restored[0].message_id, 33);
}

#[test]
fn broken_file_is_tolerated_as_empty() {
    let dir = temp_config_dir();
    let path = local_download_telegram_files::storage::state_path_for(&dir);
    fs::write(&path, "{ not json").expect("写坏文件失败");
    let store = PendingDeleteStore::new(&dir);
    assert!(
        store.load().expect("坏 JSON 不应让 load 失败").is_empty(),
        "坏文件应按空表处理"
    );

    // 顶层不是数组也按空表。
    fs::write(&path, r#"{"chat_id":1}"#).expect("写非数组文件失败");
    assert!(PendingDeleteStore::new(&dir)
        .load()
        .expect("非数组文件不应让 load 失败")
        .is_empty());

    // 数组里的坏项跳过，合法未到期项保留。
    let future = now_unix_secs() + 30;
    fs::write(
        &path,
        format!(
            r#"{{"pending_deletes":[{{"chat_id":-100123,"message_id":11,"delete_at":{}}},{{"bad":true}},[1,2]]}}"#,
            future
        ),
    )
    .expect("写混合文件失败");
    let restored = PendingDeleteStore::new(&dir)
        .load()
        .expect("混合文件不应让 load 失败");
    assert_eq!(restored.len(), 1, "只有合法未到期条目应保留");
    assert_eq!(restored[0].message_id, 11);
}

#[test]
fn write_is_atomic_and_leaves_no_temp_file() {
    let dir = temp_config_dir();
    let store = PendingDeleteStore::new(&dir);
    let path = store.path().to_path_buf();
    store
        .add(entry(-100123, 11, now_unix_secs() + 30))
        .expect("add 应成功");
    assert!(path.exists(), "落盘文件应存在");

    // 临时文件应在 rename 后消失，目录里只剩最终 JSON。
    let leftovers: Vec<_> = fs::read_dir(&dir)
        .expect("读目录失败")
        .filter_map(|item| item.ok())
        .filter(|item| item.file_name().to_string_lossy().contains("json.tmp"))
        .collect();
    assert!(leftovers.is_empty(), "原子写后不应残留临时文件");

    // 最终文件必须是可解析的完整 JSON 数组。
    let content = fs::read_to_string(&path).expect("读状态文件失败");
    let parsed: serde_json::Value = serde_json::from_str(&content).expect("状态文件应是合法 JSON");
    assert!(parsed["pending_deletes"].is_array(), "状态文件应有 pending_deletes 数组分节");
}
