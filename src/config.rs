// 配置层：把所有运行参数收敛成 Config，集中读取与校验。
// 需求：token、代理、下载目录等全部来自本地配置，代码不写死凭证或绝对路径；未来加配置只改这一处。
// 思路：dotenvy 只填充未设置的变量，终端已设置的环境变量优先级更高；token 支持环境变量与文件两种来源。

use anyhow::{anyhow, Context, Result};
use std::collections::HashSet;
use std::env;
use std::fs;
use std::path::PathBuf;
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
    // 公开群的 username（不含 @）。群设为公开并设用户名后，
    // 大文件（>20MB，Bot API 下不了）可拼 t.me/<username>/<message_id> 链接交给网页下载器手动拉取。
    pub public_group_username: String,
    // 解析站列表，格式 "优先级:URL,优先级:URL"。优先级大者优先；相等则运行时随机选。
    // 留空 = 不启用自动解析。例：2:https://telegramdownload.org,1:https://telegramdownloader.net
    // 需求：多站互为备份；限制少体验好的给高优先级；同级随机分担负载。
    // 思路：解析成 (priority, base) 列表，健康度动态降权在 large_file 层做。
    pub resolver_sites: Vec<(u8, String)>,
    // 解析间隔（毫秒）：串行解析时两次请求之间的最小间隔。
    // 需求：站点限制"同一文件 30s 冷却"，且短时间高频易触发限流；默认 30 秒。
    pub resolve_interval_ms: u64,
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
        // 公开群 username：用于给大文件生成可手动下载的 t.me 链接；留空则不打印链接。
        // 需求：Bot API 下载上限 20MB，大文件需靠公开消息链接 + 网页下载器手动拉取。
        // 思路：username 来自用户在 Telegram 群设置里设的公开链接名，这里只做配置读取与简单清洗。
        let public_group_username = env_or("PUBLIC_GROUP_USERNAME", "")
            .trim()
            .trim_start_matches('@')
            .trim_start_matches("https://t.me/")
            .trim_start_matches("t.me/")
            .to_string();
        // 解析站列表：逐项解析 "优先级:URL"，忽略格式错误的项。
        // 需求：限制少的站优先级高；同级随机；动态健康度在 large_file 层判定。
        // 思路：只做格式解析与去尾斜杠，不校验可达性（留给运行时健康探测）。
        let resolver_sites: Vec<(u8, String)> = env_or("RESOLVER_SITES", "")
            .split(',')
            .filter_map(|entry| {
                let entry = entry.trim();
                let (priority, base) = entry.split_once(':')?;
                let priority = priority.trim().parse::<u8>().ok()?;
                let base = base.trim().trim_end_matches('/').to_string();
                if base.is_empty() { None } else { Some((priority, base)) }
            })
            .collect();

        fs::create_dir_all(&download_dir)
            .with_context(|| format!("无法创建下载目录 {:?}", download_dir))?;

        // 解析间隔：环境变量可覆盖，解析失败时取默认值，不阻断启动。
        let resolve_interval_ms = env_or("RESOLVE_INTERVAL_MS", "30000")
            .parse::<u64>()
            .unwrap_or(30000);

        // base 形如 https://api.telegram.org/bot<token>，所有 API 方法都拼在它后面。
        let base = format!("{}/bot{}", api_base.trim_end_matches('/'), token);

        Ok(Self {
            base,
            poll_timeout,
            download_dir,
            delete_after,
            proxy_url,
            resolve_interval_ms,
            client_timeout: Duration::from_secs(40),
            client_connect_timeout: Duration::from_secs(10),
            allowed_chats,
            group_by_source,
            dir_template,
            public_group_username,
            resolver_sites,
        })
    }
}

// 读取环境变量，缺失或空时用默认值。
// 需求：集中一处，避免各调用点默认值不一致。
fn env_or(key: &str, default: &str) -> String {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => value,
        _ => default.to_string(),
    }
}
