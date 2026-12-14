// 按群自动下载开关存储：把每个群的开关状态存成 JSON 文件。
// 需求：默认关闭——未配置的群视为关闭；白名单只管"允许哪些群"，开关决定"当前是否下载"。
// 设计：文件形如 {"-100123":true,"-100456":false}；写入走临时文件 + rename 原子替换，
//       读取遇到不存在/损坏/类型异常时一律当空表，避免一个坏文件让整个 bot 启动失败。

use anyhow::{Context, Result};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

// 开关状态文件名：固定在配置目录下，真实文件被 .gitignore 排除，仓库只保留 example 模板。
const SWITCHES_FILE_NAME: &str = "switches.json";

// 按群开关存储。
// 需求：主循环是同步函数、后台任务是异步，多处读写同一份状态，故内部用 Mutex 串行化。
// 思路：每次 is_on/set 都从磁盘重新读再改再原子写，进程重启后状态不丢，且不需要常驻内存缓存。
pub struct SwitchStore {
    path: PathBuf,
    state: Mutex<HashMap<i64, bool>>,
}

impl SwitchStore {
    // 用配置目录构造存储：path = <config_dir>/switches.json。
    pub fn new(config_dir: &Path) -> Self {
        Self {
            path: config_dir.join(SWITCHES_FILE_NAME),
            state: Mutex::new(HashMap::new()),
        }
    }

    // 从磁盘加载状态到内存；文件不存在或损坏时用空表并告警，不返回错误。
    // 需求：坏文件不能让服务崩；默认关闭即空表语义。
    pub fn load(&self) -> Result<()> {
        let loaded = read_switches(&self.path)?;
        let mut guard = self.state.lock().expect("switch store mutex poisoned");
        *guard = loaded;
        Ok(())
    }

    // 查询某群是否开启：未配置 = false（默认关闭）。
    pub fn is_on(&self, chat_id: i64) -> bool {
        let guard = self.state.lock().expect("switch store mutex poisoned");
        guard.get(&chat_id).copied().unwrap_or(false)
    }

    // 设置某群开关并立即原子落盘；返回设置后的值。
    pub fn set(&self, chat_id: i64, enabled: bool) -> Result<bool> {
        let mut guard = self.state.lock().expect("switch store mutex poisoned");
        guard.insert(chat_id, enabled);
        write_switches_atomic(&self.path, &guard)?;
        Ok(enabled)
    }

    // 暴露文件路径，便于测试与日志定位。
    pub fn path(&self) -> &Path {
        &self.path
    }
}

// 读开关文件：缺失/损坏/非法结构都返回空表。
// 需求：容错优先于严格校验——开关是增强功能，坏文件不应阻断下载主流程。
// 思路：逐字段解析，值必须是 bool、键必须是可解析的 i64；跳过坏项而非整体失败。
fn read_switches(path: &Path) -> Result<HashMap<i64, bool>> {
    let mut result = HashMap::new();
    let content = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(result),
        Err(err) => {
            tracing::warn!(error = %err, ?path, "读取开关文件失败，按空表处理");
            return Ok(result);
        }
    };
    let parsed: Value = match serde_json::from_str(&content) {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(error = %err, ?path, "开关文件不是合法 JSON，按空表处理");
            return Ok(result);
        }
    };
    let Some(object) = parsed.as_object() else {
        tracing::warn!(?path, "开关文件顶层不是对象，按空表处理");
        return Ok(result);
    };
    for (raw_key, raw_value) in object {
        let Some(chat_id) = raw_key.parse::<i64>().ok() else {
            tracing::warn!(key = %raw_key, ?path, "开关文件含非法 chat_id，跳过");
            continue;
        };
        let Some(enabled) = raw_value.as_bool() else {
            tracing::warn!(key = %raw_key, ?path, "开关文件含非布尔值，跳过");
            continue;
        };
        result.insert(chat_id, enabled);
    }
    Ok(result)
}

// 原子写开关文件：先写同目录临时文件，再 rename 覆盖目标，避免中途崩溃留下半截 JSON。
// 需求：bot 可能在下载高峰期频繁切换开关，写入必须不破坏已有状态。
// 思路：临时文件名带进程 id，减少并发写冲突；rename 在同目录内是原子操作。
fn write_switches_atomic(path: &Path, states: &HashMap<i64, bool>) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("无法创建开关配置目录 {:?}", parent))?;
    }
    let mut object = Map::new();
    for (chat_id, enabled) in states {
        object.insert(chat_id.to_string(), json!(enabled));
    }
    let content = serde_json::to_string_pretty(&Value::Object(object))
        .context("序列化开关状态失败")?;
    let temp_path = path.with_extension(format!("json.tmp.{}", std::process::id()));
    fs::write(&temp_path, content)
        .with_context(|| format!("写入开关临时文件失败: {:?}", temp_path))?;
    fs::rename(&temp_path, path)
        .with_context(|| format!("原子替换开关文件失败: {:?}", path))?;
    Ok(())
}
