// 消息处置策略的集成测试：默认值/合法配置/坏文件/字段缺失/TTL=0。
// 需求意图：策略决定删原消息与状态回复是否发送，行为错误会误删用户消息或漏发提示；
//           每个用例用独立临时目录，不污染运行时 config/message_policy.json。

use local_download_telegram_files::message_policy::{
    MessagePolicy, StatusReplyKind,
};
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
    assert!(policy.delete_original.downloaded);
    assert!(!policy.delete_original.failed);
    assert!(!policy.delete_original.skipped_duplicate);
    assert!(!policy.delete_original.switch_off);
    for kind in [
        StatusReplyKind::Added,
        StatusReplyKind::Completed,
        StatusReplyKind::Failed,
        StatusReplyKind::SkippedDuplicate,
        StatusReplyKind::SwitchCommand,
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
          "delete_original": {"downloaded": false, "failed": true, "skipped_duplicate": true, "switch_off": true},
          "status_reply_ttl_secs": {"added": 10, "completed": 20, "failed": 0, "skipped_duplicate": 5, "switch_command": 60}
        }"#,
    )
    .expect("写配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert!(!policy.delete_original.downloaded);
    assert!(policy.delete_original.failed);
    assert!(policy.delete_original.skipped_duplicate);
    assert!(policy.delete_original.switch_off);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Added), 10);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Completed), 20);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Failed), 0);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::SkippedDuplicate), 5);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::SwitchCommand), 60);
    assert!(policy.delete_original(StatusReplyKind::Failed));
    assert!(!policy.delete_original(StatusReplyKind::Added));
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
        r#"{"delete_original": {"failed": true}, "status_reply_ttl_secs": {"failed": 0}}"#,
    )
    .expect("写部分配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    // 显式字段生效
    assert!(policy.delete_original.failed);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Failed), 0);
    // 缺失字段回退默认
    assert!(policy.delete_original.downloaded);
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Added), 30);
}

#[test]
fn negative_ttl_is_clamped_to_zero() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{"status_reply_ttl_secs": {"added": -5}}"#,
    )
    .expect("写负数配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Added), 0);
}

// TTL=0 不发消息：决策逻辑抽在 MessagePolicy::should_skip_status_reply，
// 单独测它 + api.rs 在发送前的 early-return 结构，避免依赖全局 OnceLock 与真实网络。
#[test]
fn zero_ttl_marks_reply_as_skipped() {
    let dir = temp_config_dir();
    fs::write(
        dir.join("message_policy.json"),
        r#"{"status_reply_ttl_secs": {"failed": 0}}"#,
    )
    .expect("写配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert!(policy.should_skip_status_reply(StatusReplyKind::Failed));
    assert!(!policy.should_skip_status_reply(StatusReplyKind::Added));
}

#[test]
fn read_reply_is_silent_by_default() {
    let dir = temp_config_dir();
    let policy = MessagePolicy::load(Some(&dir));
    // 已读取消息默认静音：与"已添加下载"信息重复，逐条发会刷屏。
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Read), 0);
    assert!(policy.should_skip_status_reply(StatusReplyKind::Read));
    // 静音不影响删除原消息判定：已读取不参与删除。
    assert!(!policy.delete_original(StatusReplyKind::Read));
}

#[test]
fn read_reply_can_be_enabled_by_config() {
    let dir = temp_config_dir();
    std::fs::write(
        dir.join("message_policy.json"),
        r#"{"status_reply_ttl_secs": {"read": 20}}"#,
    )
    .expect("写配置失败");
    let policy = MessagePolicy::load(Some(&dir));
    assert_eq!(policy.status_reply_ttl_secs(StatusReplyKind::Read), 20);
    assert!(!policy.should_skip_status_reply(StatusReplyKind::Read));
    // 旧配置里没有 read 字段时回退默认 0（静音），不因字段缺失而误发。
    let dir2 = temp_config_dir();
    std::fs::write(
        dir2.join("message_policy.json"),
        r#"{"status_reply_ttl_secs": {"added": 10}}"#,
    )
    .expect("写配置失败");
    let policy2 = MessagePolicy::load(Some(&dir2));
    assert_eq!(policy2.status_reply_ttl_secs(StatusReplyKind::Read), 0);
}

