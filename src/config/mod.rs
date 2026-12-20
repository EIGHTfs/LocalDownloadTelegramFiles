// 配置层：把所有运行参数收敛成 Config，集中读取与校验。
// 需求：token、代理、下载目录等全部来自本地配置，代码不写死凭证或绝对路径；未来加配置只改这一处。
// 思路：dotenvy 只填充未设置的变量，终端已设置的环境变量优先级更高；token 支持环境变量与文件两种来源。

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

// 全部运行配置的集合。
// 需求：main 不再散落 env::var 调用，配置作为一个整体传递。
// 思路：字段在 load() 里一次性解析好，使用方直接读字段，不做二次判断。
pub struct Config {
    pub base: String,
    pub poll_timeout: u64,
    pub download_dir: PathBuf,
    pub delete_after: bool,
    pub proxy_url: String,
    pub client_timeout: Duration,
    pub client_connect_timeout: Duration,
    // 白名单：允许处理的 chat_id 集合。空集合 = 拒绝所有（默认安全，必须显式授权）。
    // 需求：bot 被拉进任何群都不会擅自处理，除非运营者把该群 id 加入白名单。
    pub allowed_chats: HashSet<i64>,
    // 是否按来源群建子目录。
    pub group_by_source: bool,
    // 子目录名模板，占位符 {name}=群标题 {id}=群数字 id。
    // Telegram 官方文档 forward_origin.sender_chat 提供原始群信息；用模板让用户自定义目录格式。
    pub dir_template: String,
    // Bot API 文件体下载并发上限（环境变量 BOT_API_DOWNLOAD_CONCURRENCY，默认 2）。
    pub bot_api_download_concurrency: usize,
    // curl 直链下载并发上限（环境变量 CURL_DOWNLOAD_CONCURRENCY，默认 8）。
    pub curl_download_concurrency: usize,
    // Bot API 单文件下载上限（MB）：超过就跳过 Bot API 走解析站。
    // 官方云默认 20MB；自建/兼容服务（如本地 botapi、MTProto 代理）可调到 1900~2000。
    pub bot_api_max_download_mb: u64,
    // 解析站列表：来自 config/resolvers.json 的结构化配置，按优先级降序使用。
    // 需求：站点地址、协议与冷却间隔完全由配置决定，代码不再写死任何具体域名；
    //       优先级大者优先，相等则运行时按配置顺序轮转；空列表 = 不启用自动解析。
    pub resolver_sites: Vec<ResolverSite>,
}

impl Config {
    // 从环境/文件加载全部配置并校验。
    // 需求：敏感凭证只能来自本地文件/环境；配置错误要在启动时明确报错，不静默用默认值。
    // 思路：token 优先环境变量，为空则回退项目根目录 bot_TOKEN 文件；其余项缺失用默认值。
    pub fn load() -> Result<Self> {
        let _ = dotenvy::dotenv();

        let token = match env::var("TELEGRAM_BOT_TOKEN") {
            Ok(value) if !value.trim().is_empty() => value.trim().to_string(),
            _ => fs::read_to_string("bot_TOKEN")
                .context("TELEGRAM_BOT_TOKEN 未设置，且项目根目录找不到 bot_TOKEN 文件")?
                .trim()
                .to_string(),
        };
        if token.is_empty() {
            return Err(anyhow!("bot token 为空，请检查 .env 或 bot_TOKEN 文件"));
        }

        let api_base = env_or("TELEGRAM_API_BASE", "https://api.telegram.org");
        let poll_timeout = env_or("POLL_TIMEOUT_SECS", "25")
            .parse::<u64>()
            .context("POLL_TIMEOUT_SECS 必须是数字")?;
        let download_dir = PathBuf::from(env_or("DOWNLOAD_DIR", "./downloads"));
        let delete_after = env_or("DELETE_AFTER_DOWNLOAD", "true").eq_ignore_ascii_case("true");
        let proxy_url = env_or("HTTPS_PROXY", "");

        // 白名单：逗号分隔的 chat_id。空 = 拒绝所有（用户选择的安全默认值）。
        // 需求：运营者显式授权哪些群可被处理；未配置时不处理任何群消息。
        // 思路：解析成 HashSet<i64>，忽略无法解析的项并告警，避免一个坏值让整个配置失败。
        let allowed_chats: HashSet<i64> = env_or("ALLOWED_CHAT_IDS", "")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .filter_map(|s| match s.parse::<i64>() {
                Ok(id) => Some(id),
                Err(_) => {
                    eprintln!("白名单忽略无效 chat_id: {}", s);
                    None
                }
            })
            .collect();

        let group_by_source = env_or("GROUP_BY_SOURCE", "true").eq_ignore_ascii_case("true");
        let dir_template = env_or("SOURCE_DIR_TEMPLATE", "{name}-{id}");
        let bot_api_download_concurrency = env_or("BOT_API_DOWNLOAD_CONCURRENCY", "2")
            .trim()
            .parse::<usize>()
            .ok()
            .filter(|value| *value > 0)
            .unwrap_or(2);
        let curl_download_concurrency = env_or("CURL_DOWNLOAD_CONCURRENCY", "8")
            .trim()
            .parse::<usize>()
            .ok()
            .filter(|value| *value > 0)
            .unwrap_or(8);
        let bot_api_max_download_mb = env_or("BOT_API_MAX_DOWNLOAD_MB", "20")
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .unwrap_or(20);
        let resolver_sites = load_resolver_sites(None);

        fs::create_dir_all(&download_dir)
            .with_context(|| format!("无法创建下载目录 {:?}", download_dir))?;

        // base 形如 https://api.telegram.org/bot<token>，所有 API 方法都拼在它后面。
        let base = format!("{}/bot{}", api_base.trim_end_matches('/'), token);

        Ok(Self {
            base,
            poll_timeout,
            download_dir,
            delete_after,
            proxy_url,
            client_timeout: Duration::from_secs(40),
            client_connect_timeout: Duration::from_secs(10),
            allowed_chats,
            group_by_source,
            dir_template,
            bot_api_download_concurrency,
            curl_download_concurrency,
            bot_api_max_download_mb,
            resolver_sites,
        })
    }
}

// 解析站协议：配置只认这两个名字，代码据此分派具体请求流程，不读站点地址特征。
// 旧协议命名不副实（没有 HMAC 计算）；新名按"请求体格式 + 直链来源"命名，
// 既准确又不带站点信息。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolverProtocol {
    // 两步 REST/JSON：POST 换 token，再拼下载直链。
    JsonSameHost,
    // token + 表单：先 GET token，再 POST 表单换直链。
    FormToken,
}

    // 一个解析站的配置项。
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ResolverSite {
    // 优先级，数值大者优先；超出 u8 范围按无效条目丢弃。
    pub priority: u8,
    // 站点根地址（URL），请求路径由协议实现拼接。
    pub base: String,
    // 协议选择子，只能是 json_same_host 或 form_token。
    pub protocol: ResolverProtocol,
    // 该站两次解析之间的最小间隔（毫秒）。缺失时按 0 处理（不额外冷却）。
    // 需求：每站冷却策略不同，间隔必须由站点配置给出；非法值由 serde(default) 前的清洗流程兜底。
    #[serde(default)]
    pub interval_ms: u64,
}

// 读取结构化解析站配置。
// 需求：站点注册表是结构化数据，由 JSON 文件唯一权威承载；env 只留一个路径覆盖单值。
// 思路：默认读 <配置目录>/resolvers.json，RESOLVERS_CONFIG_DIR 可覆盖目录；
//       文件不存在、损坏、字段非法一律返回空列表（关闭自动解析），绝不阻断启动。
pub fn load_resolver_sites(config_dir: Option<&Path>) -> Vec<ResolverSite> {
    let dir = config_dir
        .map(Path::to_path_buf)
        .or_else(|| env::var_os("RESOLVERS_CONFIG_DIR").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("config"));
    let path = dir.join("resolvers.json");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "解析站配置不可读，自动解析关闭");
            return Vec::new();
        }
    };
    let raw: serde_json::Value = match serde_json::from_str(&text) {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "解析站配置损坏，自动解析关闭");
            return Vec::new();
        }
    };
    let Some(items) = raw.as_array() else {
        tracing::warn!(path = %path.display(), "解析站配置顶层不是数组，自动解析关闭");
        return Vec::new();
    };
    let mut sites = Vec::new();
    for item in items {
        match serde_json::from_value::<ResolverSite>(item.clone()) {
            Ok(site) if !site.base.trim().is_empty() => sites.push(site),
            Ok(_) => tracing::warn!(path = %path.display(), "解析站条目 base 为空，已忽略"),
            Err(err) => tracing::warn!(path = %path.display(), error = %err, "解析站条目字段非法，已忽略"),
        }
    }
    sites
}

// 把解析站配置原子写回磁盘（reload 成功/失败重建时用）。
// 需求：配置唯一的磁盘权威是 resolvers.json；内存加载后要能写回，坏文件才能"删了重建"。
pub fn save_resolver_sites(config_dir: Option<&Path>, sites: &[ResolverSite]) -> Result<()> {
    let dir = config_dir
        .map(Path::to_path_buf)
        .or_else(|| env::var_os("RESOLVERS_CONFIG_DIR").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("config"));
    let path = dir.join("resolvers.json");
    let value = serde_json::to_value(sites).context("序列化解析站配置失败")?;
    crate::storage::write_json_atomic(&path, &value)
        .with_context(|| format!("写回解析站配置失败: {:?}", path))?;
    Ok(())
}


// 需求：集中一处，避免各调用点默认值不一致。
fn env_or(key: &str, default: &str) -> String {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => value,
        _ => default.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 建临时配置目录，避免测试污染项目真实 config/。
    fn temp_config_dir(name: &str) -> PathBuf {
        let dir = env::temp_dir().join(format!("ldtf-resolvers-test-{}-{}", name, std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    // 合法配置：两种协议、优先级、字段都正确解析。
    #[test]
    fn load_resolver_sites_valid() {
        let dir = temp_config_dir("valid");
        fs::write(
            dir.join("resolvers.json"),
            r#"[
                {"priority": 2, "base": "https://site-a.example", "protocol": "json_same_host"},
                {"priority": 1, "base": "https://site-b.example", "protocol": "form_token"}
            ]"#,
        )
        .unwrap();
        let sites = load_resolver_sites(Some(&dir));
        assert_eq!(sites.len(), 2);
        assert_eq!(sites[0].priority, 2);
        assert_eq!(sites[0].base, "https://site-a.example");
        assert_eq!(sites[0].protocol, ResolverProtocol::JsonSameHost);
        assert_eq!(sites[1].protocol, ResolverProtocol::FormToken);
        assert_eq!(sites[0].interval_ms, 0, "未配置 interval_ms 时默认 0");
        let _ = fs::remove_dir_all(&dir);
    }

    // 非法 protocol：该条丢弃，合法条目保留。
    #[test]
    fn load_resolver_sites_invalid_protocol_is_skipped() {
        let dir = temp_config_dir("bad-protocol");
        fs::write(
            dir.join("resolvers.json"),
            r#"[
                {"priority": 2, "base": "https://good.example", "protocol": "json_same_host"},
                {"priority": 1, "base": "https://bad.example", "protocol": "unknown"}
            ]"#,
        )
        .unwrap();
        let sites = load_resolver_sites(Some(&dir));
        assert_eq!(sites.len(), 1);
        assert_eq!(sites[0].base, "https://good.example");
        let _ = fs::remove_dir_all(&dir);
    }

    // 冷却间隔缺失时默认 0（不冷却）；非法类型按无效条目跳过，不阻断其它站点。
    #[test]
    fn load_resolver_sites_interval_defaults_and_bad_value() {
        let dir = temp_config_dir("interval");
        fs::write(
            dir.join("resolvers.json"),
            r#"[
                {"priority": 2, "base": "https://no-interval.example", "protocol": "form_token"},
                {"priority": 1, "base": "https://valid.example", "protocol": "form_token", "interval_ms": 15000},
                {"priority": 1, "base": "https://bad.example", "protocol": "form_token", "interval_ms": "oops"}
            ]"#,
        )
        .unwrap();
        let sites = load_resolver_sites(Some(&dir));
        assert_eq!(sites.len(), 2, "非法 interval_ms 的条目应被跳过");
        assert_eq!(sites[0].interval_ms, 0, "缺失 interval_ms 默认 0");
        assert_eq!(sites[1].interval_ms, 15000);
        let _ = fs::remove_dir_all(&dir);
    }

    // 坏文件容错：不存在、非法 JSON、顶层非数组，都返回空列表不 panic。
    #[test]
    fn load_resolver_sites_bad_file_tolerated() {
        let missing = temp_config_dir("missing");
        let _ = fs::remove_dir_all(&missing);
        assert!(load_resolver_sites(Some(&missing)).is_empty());

        let dir = temp_config_dir("broken");
        fs::write(dir.join("resolvers.json"), "{ this is not json").unwrap();
        assert!(load_resolver_sites(Some(&dir)).is_empty());
        fs::write(dir.join("resolvers.json"), r#"{"priority":1}"#).unwrap();
        assert!(load_resolver_sites(Some(&dir)).is_empty());
        // 多写一个未知字段：严格按契约拒绝该条目，避免拼写错误被静默吞掉。
        fs::write(
            dir.join("resolvers.json"),
            r#"[{"priority":1,"base":"https://x.example","protocol":"json_same_host","typo":1}]"#,
        )
        .unwrap();
        assert!(load_resolver_sites(Some(&dir)).is_empty());
        let _ = fs::remove_dir_all(&dir);
    }
}

// 配置与运行状态持久化：各子模块此前平铺在 src/ 顶层，收进本目录按职责分组。
// 用 pub use 再导出，外部 `crate::config::X` 与 `crate::X` 路径均保持可用，调用点零改动。
pub mod storage;
pub mod resolver_store;
pub mod switches;
pub mod dedup_store;
pub mod pending_deletes;
pub mod inbox;

pub use storage::*;
pub use resolver_store::*;
pub use switches::*;
pub use dedup_store::*;
pub use pending_deletes::*;
pub use inbox::*;

