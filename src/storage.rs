// 统一的状态持久化入口：所有 JSON 状态文件的读写都走这里。
// 需求：此前四处各写各的（fs::write + rename），无全局写锁、无 fsync，并发/崩溃时可能覆盖或丢。
// 思路：
//  - 单写者：全局写锁串行化所有状态文件写入（一个进程内任意时刻只有一个写者在写）；
//  - 原子写：临时文件写入 → sync_all(fsync) → rename 替换 → 尽力 fsync 目录；
//  - 写失败直接返回错误，由调用方决定回退，绝不留半截内容。

use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::sync::Mutex;

// 全局写锁：串行化所有状态文件写入，避免并发覆盖（单写者模型）。
static WRITE_LOCK: Mutex<()> = Mutex::new(());

// 原子写一段文本（JSON 等）。单写者 + fsync + rename。
pub fn write_text_atomic(path: &Path, text: &str) -> std::io::Result<()> {
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    write_bytes_locked(path, text.as_bytes())
}

// 原子写 JSON Value。
pub fn write_json_atomic(path: &Path, value: &serde_json::Value) -> std::io::Result<()> {
    let text = serde_json::to_string(value)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    write_text_atomic(path, &text)
}

// 已经持有写锁的内部实现：写临时文件 → fsync 文件 → rename → fsync 目录（尽力）。
fn write_bytes_locked(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = {
        let mut name = path.as_os_str().to_os_string();
        name.push(".tmp");
        std::path::PathBuf::from(name)
    };
    {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        // fsync：确保内容真正落到磁盘后再 rename（防崩溃后 rename 生效但内容缺失）。
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    // 尽力 fsync 目录（部分文件系统不支持，忽略失败）。
    if let Some(dir) = path.parent() {
        if let Ok(dir_file) = fs::File::open(dir) {
            let _ = dir_file.sync_all();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn write_json_atomic_writes_and_leaves_no_tmp() {
        let dir = std::env::temp_dir().join(format!(
            "tg-dl-storage-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        write_json_atomic(&path, &json!({"a": 1, "b": "x"})).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["a"], 1);
        assert_eq!(parsed["b"], "x");
        // 无残留 tmp
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "不应残留 .tmp 文件");
        fs::remove_dir_all(&dir).unwrap();
    }
}
