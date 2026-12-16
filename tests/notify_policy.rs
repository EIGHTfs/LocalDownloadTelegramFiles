// 命令回复策略的集成测试：默认值/合法配置/坏文件/字段缺失/TTL=0。
// 需求意图：策略决定删原消息与命令回复是否发送，行为错误会误删用户消息或漏发提示；
//           每个用例用独立临时目录，不污染运行时 config/message_policy.json。
// 生命周期通知与重复跳过提示已由 notify 注册表接管，测试见 src/notify/mod.rs。

use local_download_telegram_files::notify::policy::{DeliveryConfig, MessagePolicy, StatusReplyKind};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_config_dir() -> PathBuf {
    let unique = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tg-dl-message-policy-test-{}-{}",
        std::process::id(),
        unique
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("创建测试目录失败");
    dir
}

#[test]
fn missing_file_uses_zero_break_defaults() {
    let dir = temp_config_dir();
    let policy = MessagePolicy::load(Some(&dir));
    assert!(!policy.delete_original.switch_off);
    for kind in [StatusReplyKind::SwitchCommand, StatusReplyKind::DedupNotice] {
        assert_eq!(policy.status_reply_ttl_secs(kind), 30, "缺省 TTL 全为 30 秒");
    }
}

#[test]
fn valid_config_is_applied() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{
          "delete_original": {"switch_off": true},
          "status_reply_ttl_secs": {"switch_command": 60, "dedup_notice": 0}
        }"#,
    )
    .expect("写配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert!(policy.delete_original.switch_off);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::SwitchCommand), 60);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::DedupNotice), 0);
    assert!(policy.delete_original(StatusReplyKind::SwitchCommand));
    // 自动去重提示不参与删原消息。
    assert!(!policy.delete_original(StatusReplyKind::DedupNotice));
}

#[test]
fn broken_file_falls_back_to_defaults() {
    let dir = temp_config_dir();
    fs::write(dir.join("message_policy.json"), "{ not json").expect("写坏文件失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert_eq!(policy, MessagePolicy::default());
}

#[test]
fn missing_fields_fall_back_individually() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{"status_reply_ttl_secs": {"switch_command": 0}}"#,
    )
    .expect("写部分配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    // 显式字段生效
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::SwitchCommand), 0);
    // 缺失字段回退默认
    assert!(!policy.delete_original.switch_off);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::DedupNotice), 30);
}

#[test]
fn negative_ttl_is_clamped_to_zero() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{"status_reply_ttl_secs": {"switch_command": -5}}"#,
    )
    .expect("写负数配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::SwitchCommand), 0);
}

#[test]
fn zero_ttl_marks_reply_as_skipped() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{"status_reply_ttl_secs": {"switch_command": 0}}"#,
    )
    .expect("写配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert!(policy.should_skip_status_reply(StatusReplyKind::SwitchCommand));
    assert!(!policy.should_skip_status_reply(StatusReplyKind::DedupNotice));
}

#[test]
fn notify_override_parses_from_json_file() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{
          "notify": {
            "read": {"delivery": {"immediate": {"ttl_secs": 20}}},
            "queued": {"delivery": {"batch": {"window_secs": 5, "max_items": 3, "ttl_secs": 15}}},
            "duplicate": {"delivery": "silent"}
          }
        }"#,
    )
    .expect("写配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    let read = policy.notify.get("read").expect("read 覆盖应存在");
    assert_eq!(read.delivery, Some(DeliveryConfig::Immediate { ttl_secs: 20 }));
    let queued = policy.notify.get("queued").expect("queued 覆盖应存在");
    assert_eq!(
        queued.delivery,
        Some(DeliveryConfig::Batch { window_secs: 5, max_items: 3, ttl_secs: 15 })
    );
    assert_eq!(policy.notify.get("duplicate").unwrap().delivery, Some(DeliveryConfig::Silent));
}
