use crate::config::ResolverSite;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

// 解析站运行健康度：记录惩罚期、轮转游标、每站上次解析时刻（冷却）。
// 需求：动态判定"体验"——某站报错/限流就临时降权，恢复后回到原优先级，不永久剔除。
// 思路：三项状态都用 Mutex 保护、进程内共享、不持久化：
//       惩罚期按站、轮转游标按优先级分组、上次解析时刻按站。
#[derive(Default)]
pub struct ResolverHealth {
    penalized_until: Mutex<HashMap<String, Instant>>,
    rotation_cursors: Mutex<HashMap<u8, usize>>,
    last_resolve: Mutex<HashMap<String, Instant>>,
}

impl ResolverHealth {
    // 站点失败：降权指定时长（由错误工厂决定，限流 15min / 5xx 5min / 断流 1min）。
    pub(super) fn penalize(&self, base: &str, duration: Duration) {
        if let Ok(mut map) = self.penalized_until.lock() {
            map.insert(base.to_string(), Instant::now() + duration);
        }
    }
    // 站点是否在惩罚期。
    fn is_penalized(&self, base: &str) -> bool {
        self.penalized_until
            .lock()
            .ok()
            .and_then(|map| map.get(base).copied())
            .map(|until| Instant::now() < until)
            .unwrap_or(false)
    }

    // 某站是否仍在自己的冷却期：间隔来自站点配置 interval_ms，未解析过的站不冷却。
    fn cooldown_remaining(&self, site: &ResolverSite) -> Duration {
        if site.interval_ms == 0 { return Duration::ZERO; }
        let last = self.last_resolve.lock().ok().and_then(|map| map.get(&site.base).copied());
        let Some(last) = last else { return Duration::ZERO; };
        Duration::from_millis(site.interval_ms).saturating_sub(last.elapsed())
    }

    // 标记某站"刚发起解析"，冷却起点取真实请求时刻。
    pub fn mark_resolved(&self, base: &str) {
        if let Ok(mut map) = self.last_resolve.lock() {
            map.insert(base.to_string(), Instant::now());
        }
    }

    // 按优先级选站并返回需要等待的冷却时间：冷却中的站跳过，全站冷却时等最早可用站。
    pub fn pick(&self, sites: &[ResolverSite]) -> Option<(ResolverSite, Duration)> {
        if sites.is_empty() { return None; }
        let mut max_priority = sites.iter().map(|site| site.priority).max()?;
        let mut earliest_cooling: Option<(ResolverSite, Duration)> = None;
        loop {
            let available: Vec<&ResolverSite> = sites
                .iter()
                .filter(|site| site.priority == max_priority && !self.is_penalized(&site.base))
                .collect();
            if !available.is_empty() {
                let ready: Vec<&ResolverSite> = available
                    .iter()
                    .copied()
                    .filter(|site| self.cooldown_remaining(site).is_zero())
                    .collect();
                if !ready.is_empty() {
                    let mut cursors = self.rotation_cursors.lock().ok()?;
                    let cursor = cursors.entry(max_priority).or_insert(0);
                    if *cursor >= ready.len() { *cursor = 0; }
                    let chosen = ready[*cursor];
                    *cursor += 1;
                    return Some((chosen.clone(), Duration::ZERO));
                }
                // 该组全在冷却：记录等待最短者，继续检查更低优先级组有没有现成可用站。
                for site in available {
                    let remaining = self.cooldown_remaining(site);
                    if earliest_cooling.as_ref().map(|(_, best)| remaining < *best).unwrap_or(true) {
                        earliest_cooling = Some((site.clone(), remaining));
                    }
                }
            }
            if max_priority == 0 { break; }
            max_priority -= 1;
        }
        if let Some(cooling) = earliest_cooling { return Some(cooling); }
        // 全部站点都在惩罚期：保持原兜底，返回最高优先级站保证至少试一次。
        let fallback = sites.iter().max_by_key(|site| site.priority)?;
        Some((fallback.clone(), Duration::ZERO))
    }
}
