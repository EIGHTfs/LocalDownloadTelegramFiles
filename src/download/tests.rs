    use super::curl::*;
    use super::files::*;
    use super::health::*;
    use super::resolver::*;
    use crate::config::{ResolverProtocol, ResolverSite};
    use std::time::Duration;
    use std::sync::atomic::{AtomicU64, Ordering};

    // 直链落盘：路径是 save_path 同目录同文件名 + .url；内容仅 URL 一行；覆盖写。
    // 需求：手动续传/复制时直接看 .url，不依赖日志（URL 含 token 不进常规日志）。
    #[test]
    fn direct_url_file_is_written_in_url_dir_and_overwritten() {
        let root = std::env::temp_dir().join(format!(
            "tg-dl-url-file-test-{}-{}",
            std::process::id(),
            TEST_URL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("创建临时目录失败");

        let unique_id = "AgADTestUniqueId";
        let url_path = direct_url_path(&root, unique_id);
        assert_eq!(url_path, root.join("url").join(format!("{}.url", unique_id)));

        let first_url = "https://dl.example/file?token=SECRET_ONE_-";
        write_direct_url_file(&root, unique_id, first_url);
        let content = std::fs::read_to_string(&url_path).expect(".url 文件应存在");
        assert_eq!(content.trim_end(), first_url, "内容应只有直链一行");
        assert_eq!(content.lines().count(), 1, "不应有多余行");

        let second_url = "https://dl.example/file?token=SECRET_TWO_-";
        write_direct_url_file(&root, unique_id, second_url);
        let content = std::fs::read_to_string(&url_path).expect(".url 文件应仍存在");
        assert_eq!(content.trim_end(), second_url, "覆盖写应更新为最新直链");

        let _ = std::fs::remove_dir_all(&root);
    }

    static TEST_URL_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

    // username 带 @ 前缀要去掉，message_id 原样进 URL。
    #[test]
    fn manual_link_strips_at_prefix() {
        assert_eq!(
            manual_link("@SomeGroup", 123),
            "https://t.me/SomeGroup/123"
        );
    }

    // username 首尾空白被 trim，不产生带空格的链接。
    #[test]
    fn manual_link_trims_whitespace() {
        assert_eq!(manual_link("  Group  ", 7), "https://t.me/Group/7");
    }

    // net 站成功响应：从嵌套 data.data.link 取出直链。
    #[test]
    fn direct_from_form_token_success_nested() {
        let body = r#"{"success":true,"data":{"data":{"link":"https://dl.example/d/abc"}}}"#;
        assert_eq!(direct_from_form_token(body), Some("https://dl.example/d/abc".to_string()));
    }

    // net 站结构扁平时也能取（兼容 data.link）。
    #[test]
    fn direct_from_form_token_success_flat() {
        let body = r#"{"success":true,"data":{"link":"https://dl.example/d/flat"}}"#;
        assert_eq!(direct_from_form_token(body), Some("https://dl.example/d/flat".to_string()));
    }

    // 失败响应不编造链接。
    #[test]
    fn direct_from_form_token_failure_returns_none() {
        assert_eq!(direct_from_form_token(r#"{"success":false}"#), None);
        assert_eq!(direct_from_form_token("not json"), None);
    }

    // org 站：从 file-info 的 token 拼 download 直链。
    #[test]
    fn direct_from_json_same_host_builds_download_url() {
        let body = r#"{"name":"a.zip","size":123,"token":"abc123"}"#;
        let path = direct_from_json_same_host(body, "https://t.me/ch/1").unwrap();
        assert!(path.starts_with("/api/download?url="));
        assert!(path.contains("token=abc123"));
    }

    // 健康度选站：优先高优先级；高优先级被降权后选次优先级。
    #[test]
    fn health_pick_prefers_high_priority_and_skips_penalized() {
        use ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |priority: u8, base: &str| ResolverSite {
            priority,
            base: base.to_string(),
            protocol: ResolverProtocol::JsonSameHost,
            interval_ms: 0,
        };
        let sites = vec![make(2, "high.example"), make(1, "low.example")];
        let health = ResolverHealth::default();
        assert_eq!(health.pick(&sites).unwrap().0.base, "high.example");
        // 把高优先级站降权，应改选低优先级。
        health.penalize("high.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "low.example");
    }

    // 轮转公共构造器：同优先级站点的顺序即配置顺序，pick 按该顺序依次选中。
    fn same_group_sites(bases: &[&str]) -> Vec<ResolverSite> {
        bases
            .iter()
            .map(|base| ResolverSite {
                priority: 1,
                base: base.to_string(),
                protocol: ResolverProtocol::FormToken,
            interval_ms: 0,
            })
            .collect()
    }

    // 两个同级站：按配置顺序 A→B→A 轮转，全组用完重置。
    #[test]
    fn health_pick_rotates_two_sites_in_order() {
        use ResolverHealth;
        let sites = same_group_sites(&["a.example", "b.example"]);
        let health = ResolverHealth::default();
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "b.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
    }

    // 三个同级站：A→B→C→A，游标到末尾后归零。
    #[test]
    fn health_pick_rotates_three_sites_and_resets() {
        use ResolverHealth;
        let sites = same_group_sites(&["a.example", "b.example", "c.example"]);
        let health = ResolverHealth::default();
        let chosen: Vec<String> = (0..4)
            .map(|_| health.pick(&sites).unwrap().0.base)
            .collect();
        assert_eq!(chosen, ["a.example", "b.example", "c.example", "a.example"]);
    }

    // 惩罚期站点跳过：A 被降权时只轮 B/C，恢复后按顺序回到 A。
    #[test]
    fn health_pick_skips_penalized_site_in_rotation() {
        use ResolverHealth;
        let sites = same_group_sites(&["a.example", "b.example", "c.example"]);
        let health = ResolverHealth::default();
        health.penalize("b.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "c.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
    }

    // 每站独立冷却：A 长冷却、B 短冷却，A 用过之后轮转自动跳过 A 选 B，不为 A 空等。
    #[test]
    fn health_pick_skips_site_in_cooldown() {
        use ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |base: &str, interval_ms: u64| ResolverSite {
            priority: 1,
            base: base.to_string(),
            protocol: ResolverProtocol::FormToken,
            interval_ms,
        };
        let sites = vec![make("a.example", 60000), make("b.example", 0)];
        let health = ResolverHealth::default();
        assert_eq!(health.pick(&sites).unwrap().0.base, "a.example");
        health.mark_resolved("a.example");
        // A 处于 60s 冷却，B 无冷却 → 直接跳过 A 选 B，返回等待 0。
        let (site, cooldown) = health.pick(&sites).unwrap();
        assert_eq!(site.base, "b.example");
        assert!(cooldown.is_zero());
    }

    // 全站冷却兜底：所有站都在冷却时返回等待最短的站 + 剩余冷却，不返回 0 等待。
    #[test]
    fn health_pick_falls_back_when_all_sites_cooling() {
        use ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |base: &str, interval_ms: u64| ResolverSite {
            priority: 1,
            base: base.to_string(),
            protocol: ResolverProtocol::FormToken,
            interval_ms,
        };
        let sites = vec![make("a.example", 120), make("b.example", 20)];
        let health = ResolverHealth::default();
        health.mark_resolved("a.example");
        health.mark_resolved("b.example");
        let (site, cooldown) = health.pick(&sites).unwrap();
        // b 的 20ms 冷却更短，先恢复；等待时间不应超过其 interval。
        assert_eq!(site.base, "b.example");
        assert!(cooldown > Duration::ZERO && cooldown <= Duration::from_millis(20));
    }

    // 全组惩罚兜底：保持原行为——仍返回最高优先级站点，保证至少尝试一次。
    #[test]
    fn health_pick_falls_back_when_whole_group_penalized() {
        use ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let sites = vec![
            ResolverSite { priority: 2, base: "high.example".to_string(), protocol: ResolverProtocol::JsonSameHost, interval_ms: 0 },
            ResolverSite { priority: 1, base: "low.example".to_string(), protocol: ResolverProtocol::FormToken, interval_ms: 0 },
        ];
        let health = ResolverHealth::default();
        health.penalize("high.example", Duration::from_secs(300));
        health.penalize("low.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "high.example");
    }

    // 优先级组切换：高优先级被惩罚时转低优先级组，低组内按顺序轮转。
    #[test]
    fn health_pick_switches_priority_groups_and_recovers() {
        use ResolverHealth;
        use crate::config::{ResolverProtocol, ResolverSite};
        let make = |priority: u8, base: &str| ResolverSite {
            priority,
            base: base.to_string(),
            protocol: if priority == 2 { ResolverProtocol::JsonSameHost } else { ResolverProtocol::FormToken },
            interval_ms: 0,
        };
        let sites = vec![
            make(2, "high.example"),
            make(1, "low-a.example"),
            make(1, "low-b.example"),
        ];
        let health = ResolverHealth::default();
        health.penalize("high.example", Duration::from_secs(300));
        assert_eq!(health.pick(&sites).unwrap().0.base, "low-a.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "low-b.example");
        assert_eq!(health.pick(&sites).unwrap().0.base, "low-a.example");
    }

    // URL 编码：保留安全字符，编码特殊字符。
    #[test]
    fn urlencode_keeps_safe_encodes_special() {
        assert_eq!(urlencode("https://t.me/a/1?x=1&y=2"), "https%3A%2F%2Ft.me%2Fa%2F1%3Fx%3D1%26y%3D2");
    }

    // 过期时间提取：直链 query 里的秒级/毫秒级时间戳都能解析。
    #[test]
    fn extract_expire_at_reads_url_timestamp() {
        let now = now_unix_secs();
        let secs = now + 7200;
        assert_eq!(
            extract_expire_at(&format!("http://dl/file?expires={}", secs), None),
            Some(secs)
        );
        // 13 位毫秒时间戳应除以 1000，不能当成秒（否则过期时间会大到离谱）。
        assert_eq!(
            extract_expire_at(&format!("http://dl/file?ts={}000", secs), None),
            Some(secs)
        );
    }

    // 过期时间提取：站点响应 expires_in（相对秒数）也能用。
    #[test]
    fn extract_expire_at_reads_expires_in() {
        let now = now_unix_secs();
        let got = extract_expire_at("http://dl/file", Some(r#"{"expires_in":3600}"#));
        assert!(got.is_some());
        let delta = got.unwrap() - now;
        assert!(delta >= 3599 && delta <= 3601, "expires_in 应转成约当前时间+3600 秒");
    }

    // 直链与响应都没有过期信息时返回 None，由调用方用兜底 TTL。
    #[test]
    fn extract_expire_at_returns_none_without_hints() {
        assert_eq!(extract_expire_at("http://dl/file", None), None);
        assert_eq!(extract_expire_at("http://dl/file?expires=abc", Some("{}")), None);
    }

    // 日志主机提取：去掉 scheme、端口、用户信息，避免把签名 URL 写进统计日志。
    #[test]
    fn url_host_extraction_strips_credentials_and_port() {
        assert_eq!(
            extract_url_host("https://u:p@cdn-host:8443/file?token=abc"),
            "cdn-host"
        );
        assert_eq!(extract_url_host("http://host-a/b"), "host-a");
    }

    // 速度计算：按 MiB/s；0 毫秒不除零。
    #[test]
    fn transfer_speed_mbps_handles_zero_duration() {
        assert_eq!(transfer_speed_mbps(1024 * 1024, 1000), 1.0);
        assert_eq!(transfer_speed_mbps(999, 0), 0.0);
    }

    // 排队 JSON 检测：queued=true / code=queued 都识别，poll 路径能取出。
    #[test]
    fn sniff_download_json_detects_queued_response() {
        let root = std::env::temp_dir().join(format!("ldtf-json-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("response.part");
        std::fs::write(
            &path,
            br#"{"queued":true,"position":10,"poll":"/api/download-status?url=x","code":"queued"}"#,
        )
        .unwrap();
        assert_eq!(
            sniff_download_json(&path),
            DownloadJsonKind::Queued {
                poll_path: "/api/download-status?url=x".to_string()
            }
        );
        std::fs::write(&path, br#"{"error":"server_busy"}"#).unwrap();
        assert_eq!(sniff_download_json(&path), DownloadJsonKind::OtherJson);
        std::fs::write(&path, b"PK\x03\x04binary-zip-content").unwrap();
        assert_eq!(sniff_download_json(&path), DownloadJsonKind::Binary);
        std::fs::remove_dir_all(root).unwrap();
    }

    // poll 相对路径拼 base；绝对 URL 原样保留。
    #[test]
    fn resolve_poll_url_joins_relative_and_keeps_absolute() {
        assert_eq!(
            resolve_poll_url("https://dl.example", "/api/download-status?url=x"),
            "https://dl.example/api/download-status?url=x"
        );
        assert_eq!(
            resolve_poll_url("https://dl.example", "api/status"),
            "https://dl.example/api/status"
        );
        assert_eq!(
            resolve_poll_url("https://dl.example", "https://cdn.example/real"),
            "https://cdn.example/real"
        );
    }

    // ready 判定：只有 ready=true 才算就绪（响应不含直链，真实文件用原 download URL 重取）。
    #[test]
    fn size_split_routes_large_around_bot_api() {
        assert!(!skip_bot_api_for(None, 20));
        assert!(!skip_bot_api_for(Some(1024), 20));
        assert!(!skip_bot_api_for(Some(20 * 1024 * 1024), 20));
        assert!(skip_bot_api_for(Some(20 * 1024 * 1024 + 1), 20));
        // 自建/兼容服务调高上限后，同样的文件不再跳过 Bot API。
        assert!(!skip_bot_api_for(Some(234 * 1024 * 1024), 2000));
        assert!(skip_bot_api_for(Some(234 * 1024 * 1024), 20));
    }

    #[test]
    fn parsed_ready_detects_ready_state() {
        assert!(parsed_ready(r#"{"ready":true,"state":"idle","reason":"ok"}"#));
        assert!(parsed_ready(r#"{"ready":true}"#));
        assert!(!parsed_ready(r#"{"ready":false,"state":"blocked"}"#));
        assert!(!parsed_ready("not json"));
        assert_eq!(
            resolve_poll_url("https://dl.example", "https://cdn.example/c"),
            "https://cdn.example/c"
        );
    }

    // 从错误文本取 poll 路径（与 finish_download 的错误格式配套）。
    #[test]
    fn poll_path_from_error_extracts_marker() {
        assert_eq!(
            poll_path_from_error("下载响应为排队 JSON，poll=/api/download-status?url=x"),
            Some("/api/download-status?url=x".to_string())
        );
        assert_eq!(poll_path_from_error("curl 下载失败: xxx"), None);
    }

    // 防误判端到端：JSON 伪文件绝不提交为最终文件，.part 被清理并带 poll 信息。
    #[test]
    fn finish_download_rejects_json_and_keeps_binary() {
        let root = std::env::temp_dir().join(format!("ldtf-finish-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let save_path = root.join("movie.zip");
        let part_path = part_path_for(&save_path);

        std::fs::write(
            &part_path,
            br#"{"queued":true,"poll":"/api/status?id=1","code":"queued"}"#,
        )
        .unwrap();
        let error = finish_download(&part_path, &save_path, None).unwrap_err();
        assert!(
            error.to_string().contains("poll=/api/status?id=1"),
            "排队错误应带 poll 路径"
        );
        assert!(!save_path.exists(), "JSON 响应绝不能提交为下载文件");
        assert!(!part_path.exists(), "伪 JSON .part 应清理，避免被当作续传断点");

        // 正常二进制仍按原逻辑提交。
        let binary = b"PK\x03\x04real-zip-content";
        std::fs::write(&part_path, binary).unwrap();
        assert_eq!(finish_download(&part_path, &save_path, None).unwrap(), binary.len());
        assert_eq!(std::fs::read(&save_path).unwrap(), binary);
        std::fs::remove_dir_all(root).unwrap();
    }

    // size 提取字段真实性：org 顶层 size/file_size，net data.data.file_size/size。
    #[test]
    fn extract_expected_size_reads_real_response_fields() {
        // org file-info 顶层 size。
        assert_eq!(
            extract_expected_size(r#"{"token":"abc","size":165000000}"#),
            Some(165_000_000)
        );
        assert_eq!(
            extract_expected_size(r#"{"token":"abc","file_size":2048}"#),
            Some(2048)
        );
        // net proxy.php 嵌套 data.data。
        assert_eq!(
            extract_expected_size(r#"{"success":true,"data":{"data":{"link":"https://x","file_size":4096}}}"#),
            Some(4096)
        );
        assert_eq!(
            extract_expected_size(r#"{"success":true,"data":{"data":{"size":8192}}}"#),
            Some(8192)
        );
        // 拿不到 size 时 None：字符串、负数、0、缺失字段都不当作有效大小。
        assert_eq!(extract_expected_size(r#"{"token":"x","size":"165000000"}"#), None);
        assert_eq!(extract_expected_size(r#"{"token":"x","size":-1}"#), None);
        assert_eq!(extract_expected_size(r#"{"token":"x","size":0}"#), None);
        assert_eq!(extract_expected_size(r#"{"token":"x"}"#), None);
        assert_eq!(extract_expected_size("not json"), None);
    }

    // 提交前大小校验：匹配通过、不符失败且删 .part、None 跳过校验。
    #[test]
    fn finish_download_size_check_matching_mismatch_and_none() {
        let root = std::env::temp_dir().join(format!("ldtf-size-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        // 匹配：正常提交。
        let exact = root.join("exact.bin");
        let part_exact = part_path_for(&exact);
        let payload = b"exact-payload";
        std::fs::write(&part_exact, payload).unwrap();
        assert_eq!(
            finish_download(&part_exact, &exact, Some(payload.len() as u64)).unwrap(),
            payload.len()
        );
        assert_eq!(std::fs::read(&exact).unwrap(), payload);

        // 不符：判失败、不 rename、删 .part（错误文本含 expected/actual）。
        let partial = root.join("partial.bin");
        let part_partial = part_path_for(&partial);
        std::fs::write(&part_partial, b"short").unwrap();
        let error = finish_download(&part_partial, &partial, Some(999))
            .unwrap_err()
            .to_string();
        assert!(error.contains("文件大小不符 expected=999 actual=5"), "{}", error);
        assert!(!partial.exists(), "大小不符绝不提交为最终文件");
        assert!(!part_partial.exists(), "大小不符删 .part，避免续出损坏文件");

        // None：跳过校验，兼容没给 size 的站点。
        let unknown = root.join("unknown.bin");
        let part_unknown = part_path_for(&unknown);
        std::fs::write(&part_unknown, b"any-size").unwrap();
        assert_eq!(
            finish_download(&part_unknown, &unknown, None).unwrap(),
            b"any-size".len()
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // 换站续传边界：size 不同/已满清 .part；size 一致未满或 size 未知可续传。
    #[test]
    fn should_restart_part_boundaries() {
        // 换站 size 不同 → 从头。
        assert!(should_restart_part(1000, Some(5000), Some(9000)));
        // 旧 .part 已到/超过新 size → 从头（无论旧站 size 是否一致）。
        assert!(should_restart_part(5000, Some(5000), Some(5000)));
        assert!(should_restart_part(6000, Some(5000), Some(5000)));
        // size 一致且未满 → 允许 -C - 续传。
        assert!(!should_restart_part(1000, Some(5000), Some(5000)));
        // 新站无 size → 沿用原续传行为；旧站无 size 但 part 未满 → 允许续传。
        assert!(!should_restart_part(1000, None, Some(5000)));
        assert!(!should_restart_part(1000, Some(5000), None));
    }

    // 缓存命中路径闭环：缓存里存的 size 被读出后传给 finish_download 校验。
    // 需求：缓存命中是大头路径，size 必须真正贯通到提交校验，不能写死 None。
    #[test]
    fn cached_size_is_used_for_download_validation() {
        let root = std::env::temp_dir().join(format!("ldtf-cache-size-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let coordinator = crate::dedup::DownloadCoordinator::new(&root);
        let future = now_unix_secs() + 3600;
        coordinator.save_link("UID", "http://cached/file".to_string(), future, Some(5000));

        // 模拟缓存命中：从缓存取回 size（与 download() 中 cached.size 同源），传给提交校验。
        let cached = coordinator.get_cached_link("UID").expect("缓存应命中");
        let save_path = root.join("cached.bin");
        let part_path = part_path_for(&save_path);
        std::fs::write(&part_path, b"partial-only").unwrap();
        let error = finish_download(&part_path, &save_path, cached.size)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("文件大小不符 expected=5000 actual=12"),
            "缓存 size 必须触发校验: {}",
            error
        );
        assert!(!save_path.exists(), "校验失败不得提交最终文件");
        assert!(!part_path.exists(), "校验失败应删 .part");

        // size 一致时正常提交。
        let payload = vec![0u8; 5000];
        std::fs::write(&part_path, &payload).unwrap();
        assert_eq!(
            finish_download(&part_path, &save_path, cached.size).unwrap(),
            5000
        );
        assert_eq!(std::fs::read(&save_path).unwrap(), payload);
        std::fs::remove_dir_all(root).unwrap();
    }

    // 传输错误分类：只有 curl18/56 能从断点续传，22(含 5xx) 必须立即换站。
    #[test]
    fn resumable_errors_only_include_transfer_interruptions() {
        assert!(is_resumable_transfer_error("curl: (18) transfer closed"));
        assert!(is_resumable_transfer_error("curl: (56) Recv failure"));
        assert!(!is_resumable_transfer_error("curl: (22) The requested URL returned error: 503"));
        assert!(!is_resumable_transfer_error("curl: (22) The requested URL returned error: 429"));
        assert_eq!(curl_error_codes("curl: (18) x curl: (56) y"), vec![18, 56]);
    }

    // .part 存在且非空时就带 -C -：resume 状态字段不影响续传决策。
    #[test]
    fn curl_command_uses_range_whenever_part_exists() {
        let root = std::env::temp_dir().join(format!("ldtf-curl-args-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let save_path = root.join("archive.zip");
        let part_path = part_path_for(&save_path);
        std::fs::write(&part_path, b"existing bytes").unwrap();

        let program = build_curl_command("", &part_path, true);
        let arguments: Vec<String> = program
            .get_args()
            .map(|argument| argument.to_string_lossy().to_string())
            .collect();
        assert_eq!(
            arguments.windows(2).find(|pair| pair[0] == "-C" && pair[1] == "-"),
            Some(vec!["-C".to_string(), "-".to_string()].as_slice()),
            "有 .part 时应带 -C -"
        );
        assert!(!arguments.iter().any(|argument| argument == "--retry"), "不应使用裸 --retry");
        std::fs::remove_dir_all(root).unwrap();
    }

    // 无 .part 时绝不发 Range：全新文件必须从 0 开始，避免 curl 对空文件 -C - 报错。
    #[test]
    fn curl_command_omits_range_for_fresh_download() {
        let root = std::env::temp_dir().join(format!("ldtf-curl-fresh-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let part_path = part_path_for(&root.join("fresh.bin"));
        assert_eq!(part_file_size(&part_path), None, "全新文件不应有 .part 大小");

        let program = build_curl_command("", &part_path, false);
        let arguments: Vec<String> = program
            .get_args()
            .map(|argument| argument.to_string_lossy().to_string())
            .collect();
        assert!(
            !arguments.windows(2).any(|pair| pair[0] == "-C"),
            "全新下载不应带 -C"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // Range 不支持的判定条件：curl(33) 且有 .part 时才清空重下，避免误清有效断点。
    #[test]
    fn range_fallback_only_on_unsupported_range() {
        let root = std::env::temp_dir().join(format!("ldtf-fallback-{}-{}", std::process::id(), 1));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let part_path = part_path_for(&root.join("fallback.bin"));
        std::fs::write(&part_path, b"stale-part").unwrap();

        let unsupported = "curl: (33) HTTP server does not seem to support byte ranges";
        let interrupted = "curl: (18) transfer closed";
        assert!(
            part_file_size(&part_path).unwrap_or(0) > 0
                && curl_error_codes(unsupported).contains(&33),
            "有 .part 且 curl(33) 时应清空重下"
        );
        assert!(
            !(curl_error_codes(interrupted).contains(&33)),
            "断流错误不应误判为 Range 不支持"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // 直链下载实测（需环境变量提供直链与代理）：
    //   TEST_DIRECT_URL=<直链> TEST_PROXY_URL=<代理> cargo test -- --ignored
    // 默认忽略：直链有时效、依赖外部站，不进常规测试；用于手动验证解析通道最后一环。
    #[test]
    #[ignore]
    fn curl_download_real_url_when_provided() {
        let url = match std::env::var("TEST_DIRECT_URL") {
            Ok(value) if !value.is_empty() => value,
            _ => return,
        };
        let proxy = std::env::var("TEST_PROXY_URL").unwrap_or_default();
        let out = std::env::temp_dir().join(format!("tg-dl-curl-test-{}", std::process::id()));
        let written = curl_download(&proxy, &url, &out, None).expect("直链下载应成功");
        assert!(written > 0, "应下载到非零字节");
        assert_eq!(std::fs::metadata(&out).unwrap().len(), written as u64, "落盘大小应与返回一致");
        let _ = std::fs::remove_file(&out);
    }

    // 路径时间戳（dl.telegramdownloader.net/dl/<id>.<unix秒>.<hash>）也能解析。
    #[test]
    fn extract_expire_at_reads_path_timestamp() {
        let now = now_unix_secs();
        let secs = now + 7200;
        let url = format!("https://dl.telegramdownloader.net/dl/abc123.{}.deadbeef", secs);
        assert_eq!(extract_expire_at(&url, None), Some(secs));
    }

    // effective_expire_at：URL 无时间戳时用 base_time + 默认 TTL 兜底。
    #[test]
    fn effective_expire_at_falls_back_to_base_plus_default_ttl() {
        let base = 1_700_000_000i64;
        assert_eq!(
            effective_expire_at("https://dl.example/file", None, base),
            base + DEFAULT_LINK_TTL_SECS
        );
    }

    // .url 清理：写入新直链时，过期的旧 .url（mtime 超过默认 TTL）会被删掉，新的保留。
    #[test]
    fn write_direct_url_file_cleans_expired_url_files() {
        let root = std::env::temp_dir().join(format!("tg-dl-urlclean-{}-{}", std::process::id(), TEST_URL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&root);
        let url_dir = root.join("url");
        std::fs::create_dir_all(&url_dir).expect("创建 url 目录失败");
        let stale = url_dir.join("STALE_UID.url");
        std::fs::write(&stale, "https://dl.example/file?token=OLD\n").unwrap();
        // 用无时间戳的 URL + 旧 mtime：清理应依据 mtime + 默认 TTL 判过期。
        let old_time = std::time::SystemTime::now() - std::time::Duration::from_secs(DEFAULT_LINK_TTL_SECS as u64 + 600);
        let file = std::fs::File::options().write(true).open(&stale).unwrap();
        file.set_modified(old_time).unwrap();
        drop(file);

        write_direct_url_file(&root, "NEW_UID", "https://dl.example/file?token=NEW");
        assert!(!stale.exists(), "过期 .url 应被清理");
        assert!(url_dir.join("NEW_UID.url").exists(), "新 .url 应存在");
        let _ = std::fs::remove_dir_all(&root);
    }

