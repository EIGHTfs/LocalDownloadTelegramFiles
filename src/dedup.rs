// 去重层：管理"已下载文件指纹"的持久化集合。
// 需求：同一文件重复转发只下载一份，且 bot 重启后仍记得历史，不能重复下载。
// 思路：以 file_unique_id 为键存进 JSON 文件；启动时读入内存 HashSet，下载成功后追加并原子落盘。
// 扩展点：将来换成 Redis/SQLite 只改这个文件的 load/save 实现，调用方不变（适配层）。

use anyhow::{Context, Result};
use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;

// 去重记录的持久化文件路径：放在下载目录下。
fn seen_file(download_dir: &PathBuf) -> PathBuf {
    download_dir.join(".seen.json")
}

// 读取已下载指纹集合；文件不存在或损坏时返回空集合，不中断启动。
// 需求：去重状态丢失最多导致重复下载，不应让程序起不来。
// 思路：解析失败只告警并返回空，写回时会重建文件。
pub fn load_seen(download_dir: &PathBuf) -> HashSet<String> {
    let path = seen_file(download_dir);
    match fs::read_to_string(&path) {
        Ok(text) => match serde_json::from_str::<Vec<String>>(&text) {
            Ok(list) => list.into_iter().collect(),
            Err(err) => {
                eprintln!("去重记录解析失败（将重建）: {}", err);
                HashSet::new()
            }
        },
        Err(_) => HashSet::new(),
    }
}

// 把一个指纹追加进去重记录并落盘。
// 需求：下载成功后立即记录，避免进程被杀时丢失去重状态。
// 思路：写回全量集合；用临时文件+rename 保证原子性，防止半截 JSON。
pub fn save_seen(download_dir: &PathBuf, seen: &HashSet<String>) -> Result<()> {
    let path = seen_file(download_dir);
    let mut values: Vec<&String> = seen.iter().collect();
    values.sort();
    let text = serde_json::to_string_pretty(&values).context("序列化去重记录失败")?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, text).with_context(|| format!("写去重临时文件失败: {:?}", tmp))?;
    fs::rename(&tmp, &path).with_context(|| format!("提交去重文件失败: {:?}", path))?;
    Ok(())
}
