// 解析站配置的运行时 store：启动时从 resolvers.json 载入内存，/reload 命令可热更新。
// 需求：resolvers.json 此前只在启动时读一次，改了必须重启；/reload 让它热重载。
// 思路：RwLock<Vec<ResolverSite>> 保存当前生效站点；下载任务从 snapshot() 取最新副本。
//       重载失败（文件坏/空）时不覆盖内存中的好配置，并把好配置原子写回磁盘覆盖坏文件。

use crate::config::{load_resolver_sites, save_resolver_sites, ResolverSite};
use std::path::PathBuf;
use std::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadOutcome {
    // 重载成功：站点数（可能为空数组是合法的"关闭自动解析"）
    Ok(usize),
    // 重载失败：文件坏/不可读，已保留内存配置并重建磁盘文件
    FailedKeptPrevious(usize),
}

pub struct ResolverStore {
    sites: RwLock<Vec<ResolverSite>>,
    config_dir: Option<PathBuf>,
}

impl ResolverStore {
    pub fn new(config_dir: Option<PathBuf>) -> Self {
        let sites = load_resolver_sites(config_dir.as_deref());
        Self {
            sites: RwLock::new(sites),
            config_dir,
        }
    }

    // 当前生效站点的快照（克隆，避免持锁跨 await）。
    pub fn snapshot(&self) -> Vec<ResolverSite> {
        self.sites
            .read()
            .expect("resolver store rwlock poisoned")
            .clone()
    }

    // 从磁盘重新加载。成功则覆盖内存 + 回写规范化配置；
    // 失败（空列表视为无效）则保留内存旧配置并把旧配置回写磁盘覆盖坏文件。
    pub fn reload(&self) -> ReloadOutcome {
        let fresh = load_resolver_sites(self.config_dir.as_deref());
        if !fresh.is_empty() {
            let count = fresh.len();
            if let Ok(mut guard) = self.sites.write() {
                *guard = fresh.clone();
            }
            let _ = save_resolver_sites(self.config_dir.as_deref(), &fresh);
            ReloadOutcome::Ok(count)
        } else {
            let kept = self.snapshot();
            let count = kept.len();
            // 坏文件直接删了从零重建：用内存中的好配置原子覆盖磁盘。
            if let Err(err) = save_resolver_sites(self.config_dir.as_deref(), &kept) {
                tracing::warn!(error = %err, "坏解析站配置重建失败");
            }
            ReloadOutcome::FailedKeptPrevious(count)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("tg-resolver-store-{}-{}", tag, std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_sites(dir: &PathBuf, text: &str) {
        fs::write(dir.join("resolvers.json"), text).unwrap();
    }

    #[test]
    fn reload_picks_up_new_sites() {
        let dir = temp_dir("reload");
        write_sites(&dir, r#"[{"priority":2,"base":"https://a.example","protocol":"json_same_host"}]"#);
        let store = ResolverStore::new(Some(dir.clone()));
        assert_eq!(store.snapshot().len(), 1);
        // 磁盘改成两站，再 reload
        write_sites(&dir, r#"[{"priority":2,"base":"https://a.example","protocol":"json_same_host"},{"priority":1,"base":"https://b.example","protocol":"form_token","interval_ms":1000}]"#);
        assert_eq!(store.reload(), ReloadOutcome::Ok(2));
        assert_eq!(store.snapshot().len(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn bad_file_keeps_memory_and_rebuilds_disk() {
        let dir = temp_dir("badfile");
        let good = r#"[{"priority":2,"base":"https://a.example","protocol":"json_same_host"}]"#;
        write_sites(&dir, good);
        let store = ResolverStore::new(Some(dir.clone()));
        // 把磁盘写坏
        write_sites(&dir, "{ this is broken");
        assert_eq!(store.reload(), ReloadOutcome::FailedKeptPrevious(1));
        assert_eq!(store.snapshot().len(), 1, "内存好配置必须保留");
        let restored = fs::read_to_string(dir.join("resolvers.json")).unwrap();
        assert!(restored.contains("a.example"), "坏文件应被内存好配置重建");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reload_from_missing_file_keeps_previous() {
        let dir = temp_dir("missing");
        write_sites(&dir, r#"[{"priority":2,"base":"https://a.example","protocol":"json_same_host"}]"#);
        let store = ResolverStore::new(Some(dir.clone()));
        fs::remove_file(dir.join("resolvers.json")).unwrap();
        assert_eq!(store.reload(), ReloadOutcome::FailedKeptPrevious(1));
        assert!(dir.join("resolvers.json").exists(), "缺失文件应被重建");
        let _ = fs::remove_dir_all(&dir);
    }
}
