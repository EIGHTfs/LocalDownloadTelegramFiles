// 去重状态存储：per-chat 自动去重开关 + 待清理的重复消息对记录。
// 需求：/dedup 命令需要记住"哪些重复文件消息 + 对应 bot 跳过回复"尚未清理，
//       以及每个群是否开启自动去重（默认关）。进程重启后记录必须保留。
// 设计：文件 config/dedup.json，形如
//       {"auto":{"-1001":true},"pending":[{"chat_id":-1001,"dup_message_id":11,"reply_message_id":12}]}
//       写入走临时文件 + rename 原子替换；缺失/损坏/字段异常一律容错为空态。

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const DEDUP_FILE_NAME: &str = "dedup.json";

// 一组待清理记录：重复文件消息与 bot 的"跳过重复"回复成对出现。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingDedup {
    pub chat_id: i64,
    pub dup_message_id: i64,
    pub reply_message_id: i64,
}

// 磁盘结构：auto 标记按 chat_id 存；pending 是平铺列表。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct DedupFile {
    auto: HashMap<i64, bool>,
    pending: Vec<PendingDedup>,
}

// 去重状态存储：内存态与磁盘态一一对应，所有修改在 Mutex 内串行并立即原子落盘。
pub struct DedupStore {
    path: PathBuf,
    state: Mutex<DedupFile>,
}

impl DedupStore {
    // 用配置目录构造：path = <config_dir>/dedup.json。
    pub fn new(config_dir: &Path) -> Self {
        Self {
            path: config_dir.join(DEDUP_FILE_NAME),
            state: Mutex::new(DedupFile::default()),
        }
    }

    // 从磁盘加载；坏文件/非法字段一律按空态处理，不阻断启动。
    pub fn load(&self) -> Result<()> {
        let loaded = read_dedup_file(&self.path)?;
        let mut guard = self.state.lock().expect("dedup store mutex poisoned");
        *guard = loaded;
        Ok(())
    }

    // 查某群自动去重是否开启：未配置 = false（默认关）。
    pub fn is_auto(&self, chat_id: i64) -> bool {
        let guard = self.state.lock().expect("dedup store mutex poisoned");
        guard.auto.get(&chat_id).copied().unwrap_or(false)
    }

    // 设置某群自动去重开关并原子落盘。
    pub fn set_auto(&self, chat_id: i64, enabled: bool) -> Result<()> {
        let mut guard = self.state.lock().expect("dedup store mutex poisoned");
        guard.auto.insert(chat_id, enabled);
        write_dedup_file(&self.path, &guard)
    }

    // 追加一组待清理记录并原子落盘。
    pub fn add_pending(&self, record: PendingDedup) -> Result<()> {
        let mut guard = self.state.lock().expect("dedup store mutex poisoned");
        guard.pending.push(record);
        write_dedup_file(&self.path, &guard)
    }

    // 取出某群全部待清理记录并清空（调用方负责逐条删除消息）。
    // 需求：/dedup 手动清理是"取走并清空"语义——取走后即使删除失败也不重复尝试，
    //       避免下次 /dedup 反复删已不存在的消息。
    pub fn take_pending(&self, chat_id: i64) -> Result<Vec<PendingDedup>> {
        let mut guard = self.state.lock().expect("dedup store mutex poisoned");
        let (mine, others): (Vec<_>, Vec<_>) = guard
            .pending
            .drain(..)
            .partition(|record| record.chat_id == chat_id);
        guard.pending = others;
        write_dedup_file(&self.path, &guard)?;
        Ok(mine)
    }

    // 移除一组已清理的待办（按 chat + dup_message_id 定位）；自动去重删除成功后调用。
    pub fn remove_pending(&self, chat_id: i64, dup_message_id: i64) -> Result<()> {
        let mut guard = self.state.lock().expect("dedup store mutex poisoned");
        guard
            .pending
            .retain(|record| !(record.chat_id == chat_id && record.dup_message_id == dup_message_id));
        write_dedup_file(&self.path, &guard)
    }

    // 全部待清理记录快照：启动恢复用（自动去重群遗留的未完成删除）。
    pub fn pending_snapshot(&self) -> Vec<PendingDedup> {
        let guard = self.state.lock().expect("dedup store mutex poisoned");
        guard.pending.clone()
    }

    // 暴露文件路径供日志与测试核对。
    pub fn path(&self) -> &Path {
        &self.path
    }
}

// 读文件：不存在/非法 JSON/顶层非对象都按空态；逐字段过滤坏项。
fn read_dedup_file(path: &Path) -> Result<DedupFile> {
    let content = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(DedupFile::default()),
        Err(err) => {
            tracing::warn!(error = %err, ?path, "读取去重状态失败，按空态处理");
            return Ok(DedupFile::default());
        }
    };
    let parsed: serde_json::Value = match serde_json::from_str(&content) {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(error = %err, ?path, "去重状态文件损坏，按空态处理");
            return Ok(DedupFile::default());
        }
    };
    let Some(object) = parsed.as_object() else {
        tracing::warn!(?path, "去重状态顶层不是对象，按空态处理");
        return Ok(DedupFile::default());
    };
    let mut result = DedupFile::default();
    if let Some(auto) = object.get("auto").and_then(|value| value.as_object()) {
        for (raw_chat_id, enabled) in auto {
            if let (Ok(chat_id), Some(enabled)) = (raw_chat_id.parse::<i64>(), enabled.as_bool()) {
                result.auto.insert(chat_id, enabled);
            }
        }
    }
    if let Some(pending) = object.get("pending").and_then(|value| value.as_array()) {
        for item in pending {
            let Some(chat_id) = item.get("chat_id").and_then(|value| value.as_i64()) else { continue };
            let Some(dup_message_id) = item.get("dup_message_id").and_then(|value| value.as_i64()) else { continue };
            let Some(reply_message_id) = item.get("reply_message_id").and_then(|value| value.as_i64()) else { continue };
            result.pending.push(PendingDedup { chat_id, dup_message_id, reply_message_id });
        }
    }
    Ok(result)
}

// 原子写：临时文件 + rename，避免中途崩溃留下半截 JSON。
fn write_dedup_file(path: &Path, state: &DedupFile) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("创建去重状态目录失败: {:?}", parent))?;
    }
    let content = serde_json::to_string_pretty(state).context("序列化去重状态失败")?;
    let temp_path = path.with_extension(format!("json.tmp.{}", std::process::id()));
    fs::write(&temp_path, content)
        .with_context(|| format!("写去重状态临时文件失败: {:?}", temp_path))?;
    fs::rename(&temp_path, path).with_context(|| format!("原子替换去重状态文件失败: {:?}", path))?;
    Ok(())
}
