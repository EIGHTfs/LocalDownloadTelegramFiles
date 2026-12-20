// 按群开关 SwitchStore 的集成测试：覆盖默认关闭、读写往返、原子写与坏文件容错。
// 需求：开关逻辑是"默认关闭 + 白名单独立"的关键门禁，必须有单测钉死行为，
//       防止后续改动把默认状态翻成开启或让坏文件拖垮服务。

use local_download_telegram_files::switches::SwitchStore;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

// 每次测试用独立临时目录，避免用例之间互相污染状态文件。
static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_config_dir() -> PathBuf {
    let unique = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tg-dl-switches-test-{}-{}",
        std::process::id(),
        unique
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("创建测试目录失败");
    dir
}

#[test]
fn default_is_off_when_file_missing() {
    let dir = temp_config_dir();
    let store = SwitchStore::new(&dir);
    store.load().expect("load 空目录应成功");
    assert!(!store.is_on(-100123), "未配置的群必须默认关闭");
}

#[test]
fn set_and_reload_round_trip() {
    let dir = temp_config_dir();
    let store = SwitchStore::new(&dir);
    store.load().expect("load 应成功");
    assert_eq!(store.set(-100123, true).expect("set on 应成功"), true);
    assert!(store.is_on(-100123));
    assert!(!store.is_on(-100456), "另一个未配置群仍应默认关闭");

    // 重建 store 模拟进程重启：状态必须从磁盘恢复。
    let reloaded = SwitchStore::new(&dir);
    reloaded.load().expect("reload 应成功");
    assert!(reloaded.is_on(-100123), "重启后开启状态应保留");
    assert!(!reloaded.is_on(-100456));

    reloaded.set(-100123, false).expect("set off 应成功");
    assert!(!reloaded.is_on(-100123));
}

#[test]
fn broken_file_is_tolerated_as_empty() {
    let dir = temp_config_dir();
    let path = local_download_telegram_files::storage::state_path_for(&dir);
    fs::write(&path, "{ this is not json").expect("写坏文件失败");
    let store = SwitchStore::new(&dir);
    store.load().expect("坏文件不应让 load 失败");
    assert!(!store.is_on(-100123), "坏文件应按空表处理（默认关闭）");

    // 顶层不是对象也按空表。
    fs::write(&path, "[1,2,3]").expect("写数组文件失败");
    let store = SwitchStore::new(&dir);
    store.load().expect("非对象文件不应让 load 失败");
    assert!(!store.is_on(-100123));
}

#[test]
fn invalid_entries_are_skipped() {
    let dir = temp_config_dir();
    let path = local_download_telegram_files::storage::state_path_for(&dir);
    fs::write(
        &path,
        r#"{"state:switches":{"-100123":true,"not_a_number":true,"-100456":"yes"}}"#,
    )
    .expect("写混合文件失败");
    let store = SwitchStore::new(&dir);
    store.load().expect("含坏项的文件不应让 load 失败");
    assert!(store.is_on(-100123), "合法项应被读取");
    assert!(!store.is_on(-100456), "非布尔值的项应被跳过");
}

#[test]
fn atomic_write_leaves_valid_json() {
    let dir = temp_config_dir();
    let store = SwitchStore::new(&dir);
    store.load().expect("load 应成功");
    store.set(-100123, true).expect("set 应成功");
    store.set(-100456, true).expect("set 应成功");

    let path = store.path();
    let raw = fs::read_to_string(path).expect("开关文件应存在");
    let parsed: serde_json::Value = serde_json::from_str(&raw).expect("落盘内容必须是合法 JSON");
    assert_eq!(parsed["state:switches"].get("-100123").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(parsed["state:switches"].get("-100456").and_then(|v| v.as_bool()), Some(true));
}
