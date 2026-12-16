// 命令回复策略的集成测试：默认值/合法配置/坏文件/字段缺失/TTL=0。
// 需求意图：策略决定删原消息与命令回复是否发送，行为错误会误删用户消息或漏发提示；
//           每个用例用独立临时目录，不污染运行时 config/message_policy.json。
// 生命周期通知（已读取/已添加/已完成/失败）已由 notify 注册表接管，测试见 src/notify/mod.rs。

use local_download_telegram_files::notify::policy::{MessagePolicy, StatusReplyKind};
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
    assert!(!policy.delete_original.skipped_duplicate);
    assert!(!policy.delete_original.switch_off);
    for kind in [
        StatusReplyKind::SkippedDuplicate,
        StatusReplyKind::SwitchCommand,
        StatusReplyKind::DedupNotice,
    ] {
        assert_eq!(policy.status_reply_ttl_secs(kind), 30, "缺省 TTL 全为 30 秒");
    }
}

#[test]
fn valid_config_is_applied() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{
          "delete_original": {"skipped_duplicate": true, "switch_off": true},
          "status_reply_ttl_secs": {"skipped_duplicate": 5, "switch_command": 60, "dedup_notice": 0}
        }"#,
    )
    .expect("写配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert!(policy.delete_original.skipped_duplicate);
    assert!(policy.delete_original.switch_off);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::SkippedDuplicate), 5);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::SwitchCommand), 60);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::DedupNotice), 0);
    assert!(policy.delete_original(StatusReplyKind::SkippedDuplicate));
    assert!(policy.delete_original(StatusReplyKind::SwitchCommand));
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
        r#"{"delete_original": {"skipped_duplicate": true}, "status_reply_ttl_secs": {"switch_command": 0}}"#,
    )
    .expect("写部分配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    // 显式字段生效
    assert!(policy.delete_original.skipped_duplicate);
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
    assert!(!policy.should_skip_status_reply(StatusReplyKind::SkippedDuplicate));
}
