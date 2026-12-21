use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::state::{now_secs, App};
use crate::util::{decode_entities, now_millis, read_capped, strip_tags};

fn default_interval() -> u64 {
    60
}

fn default_true() -> bool {
    true
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct FeedSource {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub url: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct FeedRule {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    /// Words that must all appear (or a `/regex/`).
    #[serde(default)]
    pub include: String,
    /// Any of these words excludes the item.
    #[serde(default)]
    pub exclude: String,
    /// "all" (any release) or "new_only" (one per episode).
    #[serde(default = "default_episodes")]
    pub episodes: String,
    #[serde(default)]
    pub dest: Option<String>,
    #[serde(default)]
    pub dir: Option<String>,
    #[serde(default = "default_true")]
    pub auto: bool,
}

fn default_episodes() -> String {
    "new_only".to_string()
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct FeedHit {
    pub time: u64,
    pub feed: String,
    pub feed_id: String,
    pub title: String,
    pub source: String,
    pub rule: String,
    pub action: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct FeedsData {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_interval")]
    pub interval_mins: u64,
    #[serde(default)]
    pub feeds: Vec<FeedSource>,
    #[serde(default)]
    pub rules: Vec<FeedRule>,
    /// Seen item keys per `rule_id|feed_id`.
    #[serde(default)]
    pub seen: HashMap<String, Vec<String>>,
    #[serde(default)]
    pub last_check: u64,
    #[serde(default)]
    pub last_status: String,
    #[serde(default)]
    pub recent: Vec<FeedHit>,
}

impl Default for FeedsData {
    fn default() -> Self {
        FeedsData {
            enabled: false,
            interval_mins: 60,
            feeds: Vec::new(),
            rules: Vec::new(),
            seen: HashMap::new(),
            last_check: 0,
            last_status: String::new(),
            recent: Vec::new(),
        }
    }
}

pub fn load(config_dir: &std::path::Path) -> FeedsData {
    std::fs::read(config_dir.join("feeds.json"))
        .ok()
        .and_then(|d| serde_json::from_slice::<FeedsData>(&d).ok())
        .unwrap_or_default()
}

pub fn save(app: &App, data: &FeedsData) {
    if let Ok(bytes) = serde_json::to_vec_pretty(data) {
        let _ = std::fs::write(app.config_dir.join("feeds.json"), bytes);
    }
}

pub fn normalize(data: &mut FeedsData) {
    let stamp = now_millis();
    if data.interval_mins < 1 {
        data.interval_mins = 60;
    }
    for (i, f) in data.feeds.iter_mut().enumerate() {
        f.url = f.url.trim().to_string();
        if f.id.trim().is_empty() {
            f.id = format!("f{stamp}{i}");
        }
        if f.name.trim().is_empty() {
            f.name = f
                .url
                .split("://")
                .nth(1)
                .unwrap_or(&f.url)
                .split('/')
                .next()
                .unwrap_or("feed")
                .to_string();
        }
    }
    for (i, r) in data.rules.iter_mut().enumerate() {
        if r.id.trim().is_empty() {
            r.id = format!("r{stamp}{i}");
        }
        if r.episodes.trim().is_empty() {
            r.episodes = "all".into();
        }
        if r.name.trim().is_empty() {
            r.name = if r.include.trim().is_empty() {
                "All items".into()
            } else {
                r.include.trim().to_string()
            };
        }
    }
}

#[derive(Clone, Debug)]
pub struct FeedItem {
    pub title: String,
    pub source: Option<String>,
}

fn clean_cdata(s: &str) -> String {
    let t = s.trim();
    let t = t
        .strip_prefix("<![CDATA[")
        .and_then(|x| x.strip_suffix("]]>"))
        .unwrap_or(t);
    strip_tags(t)
}

/// Parse RSS 2.0 / Atom feed XML into compact items.
pub fn parse_feed(xml: &str) -> Vec<FeedItem> {
    let item_re = Regex::new(r"(?is)<item(?:\s[^>]*)?>(.*?)</item>").unwrap();
    let entry_re = Regex::new(r"(?is)<entry(?:\s[^>]*)?>(.*?)</entry>").unwrap();
    let mut blocks: Vec<(usize, String)> = Vec::new();
    for caps in item_re.captures_iter(xml) {
        if let Some(m) = caps.get(1) {
            blocks.push((m.start(), m.as_str().to_string()));
        }
    }
    for caps in entry_re.captures_iter(xml) {
        if let Some(m) = caps.get(1) {
            blocks.push((m.start(), m.as_str().to_string()));
        }
    }
    blocks.sort_by_key(|(pos, _)| *pos);

    let title_re = Regex::new(r"(?is)<title[^>]*>(.*?)</title>").unwrap();
    let link_text_re = Regex::new(r"(?is)<link[^>]*>\s*([^<]+?)\s*</link>").unwrap();
    let link_tag_re = Regex::new(r"(?is)<link\b[^>]*>").unwrap();
    let guid_re = Regex::new(r"(?is)<(?:guid|id)[^>]*>([^<]+)</(?:guid|id)>").unwrap();
    let enc_re = Regex::new(r"(?is)<enclosure\b[^>]*>").unwrap();
    let magnet_uri_re = Regex::new(r"(?is)<magnetURI[^>]*>\s*([^<]+?)\s*</magnetURI>").unwrap();
    let magnet_any_re = Regex::new(r#"(?i)magnet:\?[^"'<>\s]+"#).unwrap();
    let hash_re = Regex::new(r"(?i)<(?:nyaa:)?infoHash[^>]*>\s*([0-9a-f]{32,40})\s*<").unwrap();
    let torrent_re = Regex::new(r#"(?i)https?://[^"'<>\s]+\.torrent(?:\?[^"'<>\s]*)?"#).unwrap();
    let attr_re = Regex::new(r#"(?is)([a-zA-Z_:][a-zA-Z0-9_:.-]*)\s*=\s*(?:"([^"]*)"|'([^']*)')"#).unwrap();

    let attr_val = |tag: &str, name: &str| -> Option<String> {
        for c in attr_re.captures_iter(tag) {
            if c.get(1).map(|m| m.as_str().eq_ignore_ascii_case(name)).unwrap_or(false) {
                let v = c.get(2).or_else(|| c.get(3))?.as_str();
                return Some(decode_entities(v));
            }
        }
        None
    };

    let mut out = Vec::new();
    for (_, block) in blocks {
        let title = title_re
            .captures(&block)
            .and_then(|c| c.get(1))
            .map(|m| clean_cdata(m.as_str()))
            .unwrap_or_default();
        if title.is_empty() {
            continue;
        }
        let guid = guid_re
            .captures(&block)
            .and_then(|c| c.get(1))
            .map(|m| decode_entities(m.as_str().trim()))
            .filter(|s| !s.is_empty());

        let mut source: Option<String> = None;
        // 1. Explicit magnetURI tag or a magnet anywhere in the item.
        if let Some(m) = magnet_uri_re
            .captures(&block)
            .and_then(|c| c.get(1))
            .map(|m| decode_entities(m.as_str().trim()))
        {
            if m.starts_with("magnet:") {
                source = Some(m);
            }
        }
        if source.is_none() {
            let decoded = decode_entities(&block);
            if let Some(m) = magnet_any_re.find(&decoded) {
                source = Some(m.as_str().to_string());
            }
        }
        // 2. nyaa:infoHash -> magnet.
        if source.is_none() {
            if let Some(hash) = hash_re
                .captures(&block)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().to_ascii_lowercase())
            {
                source = Some(format!("magnet:?xt=urn:btih:{hash}&dn={title}"));
            }
        }
        // 3. Enclosure URL.
        if source.is_none() {
            for m in enc_re.find_iter(&block) {
                if let Some(url) = attr_val(m.as_str(), "url") {
                    if url.starts_with("http://") || url.starts_with("https://") || url.starts_with("magnet:") {
                        source = Some(url);
                        break;
                    }
                }
            }
        }
        // 4. Atom <link href> / RSS <link>text</link>.
        if source.is_none() {
            let mut fallback: Option<String> = None;
            for m in link_tag_re.find_iter(&block) {
                if let Some(href) = attr_val(m.as_str(), "href") {
                    if href.starts_with("magnet:") || href.to_ascii_lowercase().contains(".torrent") {
                        source = Some(href);
                        break;
                    }
                    if fallback.is_none() && (href.starts_with("http://") || href.starts_with("https://")) {
                        fallback = Some(href);
                    }
                }
            }
            if source.is_none() {
                source = fallback;
            }
            if source.is_none() {
                if let Some(link) = link_text_re
                    .captures(&block)
                    .and_then(|c| c.get(1))
                    .map(|m| decode_entities(m.as_str().trim()))
                    .filter(|s| s.starts_with("http") || s.starts_with("magnet:"))
                {
                    source = Some(link);
                }
            }
        }
        // 5. guid fallback.
        if source.is_none() {
            if let Some(g) = &guid {
                if g.starts_with("http://") || g.starts_with("https://") || g.starts_with("magnet:") {
                    source = Some(g.clone());
                }
            }
        }
        // 6. Any .torrent URL in the item.
        if source.is_none() {
            let decoded = decode_entities(&block);
            if let Some(m) = torrent_re.find(&decoded) {
                source = Some(m.as_str().to_string());
            }
        }
        out.push(FeedItem { title, source });
    }
    out
}

fn rule_matches(title: &str, rule: &FeedRule) -> bool {
    let lower = title.to_ascii_lowercase();
    let inc = rule.include.trim();
    if !inc.is_empty() {
        if inc.len() > 2 && inc.starts_with('/') && inc.ends_with('/') {
            if let Ok(re) = Regex::new(&format!("(?i){}", &inc[1..inc.len() - 1])) {
                if !re.is_match(title) {
                    return false;
                }
            }
        } else {
            for w in inc.split_whitespace() {
                if !lower.contains(&w.to_ascii_lowercase()) {
                    return false;
                }
            }
        }
    }
    for w in rule.exclude.split_whitespace() {
        if !w.is_empty() && lower.contains(&w.to_ascii_lowercase()) {
            return false;
        }
    }
    true
}

fn norm_text(s: &str) -> String {
    let n: String = s
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { ' ' })
        .collect();
    n.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Bookkeeping key for an item under a rule. `new_only` collapses releases
/// of the same episode (S01E02 / 1x02 / " - 12") to one key.
pub fn item_key(title: &str, episodes: &str) -> String {
    if episodes == "new_only" {
        if let Ok(re) = Regex::new(r"(?i)s(\d{1,2})\s*[._ -]?\s*e(\d{1,3})") {
            if let Some(c) = re.captures(title) {
                let s: u32 = c[1].parse().unwrap_or(0);
                let e: u32 = c[2].parse().unwrap_or(0);
                return format!("s{s:02}e{e:02}");
            }
        }
        if let Ok(re) = Regex::new(r"(?i)\b(\d{1,2})x(\d{1,3})\b") {
            if let Some(c) = re.captures(title) {
                let s: u32 = c[1].parse().unwrap_or(0);
                let e: u32 = c[2].parse().unwrap_or(0);
                return format!("s{s:02}e{e:02}");
            }
        }
        if let Ok(re) = Regex::new(r"(?i)\bseason\s*(\d{1,2}).*?episode\s*(\d{1,3})\b") {
            if let Some(c) = re.captures(title) {
                let s: u32 = c[1].parse().unwrap_or(0);
                let e: u32 = c[2].parse().unwrap_or(0);
                return format!("s{s:02}e{e:02}");
            }
        }
        if let Ok(re) = Regex::new(r"\s-\s(\d{1,3})(?:v\d)?(?:\b|\[)") {
            if let Some(c) = re.captures(title) {
                let e: u32 = c[1].parse().unwrap_or(0);
                let show = norm_text(&title[..c.get(0).unwrap().start()]);
                return format!("{}|e{e:02}", &show[..show.len().min(80)]);
            }
        }
    }
    norm_text(title)
}

fn looks_like_torrent_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    let path = lower.split(['?', '#']).next().unwrap_or(&lower);
    path.ends_with(".torrent")
}

async fn add_torrent_url(app: &Arc<App>, url: &str, dest: Option<&str>) -> Result<()> {
    let before = if dest.is_some() {
        crate::torrent::list()
            .await
            .iter()
            .filter_map(|t| t.get("id").and_then(|v| v.as_u64()))
            .collect::<HashSet<u64>>()
    } else {
        HashSet::new()
    };
    let bytes = tokio::time::timeout(Duration::from_secs(20), async {
        let r = app
            .http
            .get(url)
            .header(reqwest::header::USER_AGENT, "Harbor/0.3")
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(anyhow!("HTTP {}", r.status()));
        }
        read_capped(r, 32 * 1024 * 1024).await
    })
    .await
    .map_err(|_| anyhow!("torrent download timed out"))??;
    let added = crate::torrent::add_file(app, bytes).await?;
    if let Some(dest) = dest {
        let mut id = added.get("id").and_then(|v| v.as_u64());
        if id.is_none() {
            let after = crate::torrent::list().await;
            id = after
                .iter()
                .filter_map(|t| t.get("id").and_then(|v| v.as_u64()))
                .find(|i| !before.contains(i));
        }
        if let Some(id) = id {
            app.set_torrent_dest(id, dest.to_string());
        }
    }
    Ok(())
}

async fn dispatch(app: &Arc<App>, item: &FeedItem, source: &str, rule: &FeedRule) -> Result<String> {
    if source.starts_with("magnet:") {
        crate::search::add_magnet_with_dest(app, source, rule.dest.as_deref()).await?;
        Ok("added torrent".into())
    } else if looks_like_torrent_url(source) {
        add_torrent_url(app, source, rule.dest.as_deref()).await?;
        Ok("added .torrent".into())
    } else if source.starts_with("http://") || source.starts_with("https://") {
        let name = if crate::download::name_from_url(source)
            .map(|n| n.rsplit('.').next().map(|e| e.len() <= 8).unwrap_or(false))
            .unwrap_or(false)
        {
            String::new()
        } else {
            String::new()
        };
        let _ = name;
        app.add_task_named(
            source,
            rule.dir.clone(),
            rule.dest.clone(),
            None,
            &crate::sort::category_for(&item.title),
        );
        crate::download::schedule(app);
        Ok("added download".into())
    } else {
        Err(anyhow!("unsupported link"))
    }
}

/// Fetch due feeds (or all when forced) and apply rules.
pub async fn poll_feeds(app: &Arc<App>, force: bool) -> String {
    let _guard = app.feeds_lock.lock().await;
    let data_snapshot = app.feeds.lock().unwrap().clone();
    if !force && !data_snapshot.enabled {
        return "Feeds disabled".into();
    }
    if data_snapshot.feeds.is_empty() {
        return "No feeds configured".into();
    }
    let data = data_snapshot;
    let mut seen = data.seen.clone();
    let mut recent = data.recent.clone();
    let mut added_total = 0u64;
    let mut errors: Vec<String> = Vec::new();
    let mut per_rule_feed: HashMap<(String, String), usize> = HashMap::new();

    for feed in data.feeds.clone() {
        if feed.url.is_empty() {
            continue;
        }
        let body = tokio::time::timeout(Duration::from_secs(10), async {
            let r = app
                .http
                .get(&feed.url)
                .header(reqwest::header::USER_AGENT, "Harbor/0.3 (RSS reader)")
                .send()
                .await?;
            if !r.status().is_success() {
                return Err(anyhow!("HTTP {}", r.status()));
            }
            read_capped(r, 2 * 1024 * 1024).await
        })
        .await;
        let xml = match body {
            Ok(Ok(b)) => String::from_utf8_lossy(&b).to_string(),
            Ok(Err(e)) => {
                errors.push(format!("{}: {e:#}", feed.name));
                continue;
            }
            Err(_) => {
                errors.push(format!("{}: timed out", feed.name));
                continue;
            }
        };
        let mut items = parse_feed(&xml);
        if items.is_empty() {
            errors.push(format!("{}: no items or invalid feed", feed.name));
            continue;
        }
        items.reverse(); // oldest first so seen keys stay chronological
        // A rule+feed pair is baselined on its first successful feed read:
        // all current matches are recorded silently, then later polls act on
        // genuinely new items only. Missing keys are initialized up front so
        // every item in this first read counts as part of the baseline.
        let mut fresh_rules: HashSet<String> = HashSet::new();
        for rule in &data.rules {
            let key = format!("{}|{}", rule.id, feed.id);
            if !seen.contains_key(&key) {
                fresh_rules.insert(key.clone());
                seen.insert(key, Vec::new());
            }
        }
        for item in items {
            let Some(source) = item.source.clone() else {
                continue;
            };
            for rule in data.rules.clone() {
                if !rule_matches(&item.title, &rule) {
                    continue;
                }
                let key = format!("{}|{}", rule.id, feed.id);
                let baseline = fresh_rules.contains(&key);
                let items_seen = seen.entry(key.clone()).or_default();
                let item_key = item_key(&item.title, &rule.episodes);
                if items_seen.iter().any(|k| *k == item_key) {
                    continue;
                }
                if baseline {
                    items_seen.push(item_key);
                    if items_seen.len() > 300 {
                        let drop = items_seen.len() - 300;
                        items_seen.drain(0..drop);
                    }
                    continue;
                }
                if !rule.auto {
                    let already = recent.iter().any(|h| h.rule == rule.name && h.source == source);
                    if !already {
                        recent.insert(
                            0,
                            FeedHit {
                                time: now_secs(),
                                feed: feed.name.clone(),
                                feed_id: feed.id.clone(),
                                title: item.title.clone(),
                                source: source.clone(),
                                rule: rule.name.clone(),
                                action: "matched".into(),
                            },
                        );
                    }
                    continue;
                }
                let counter = per_rule_feed.entry((rule.id.clone(), feed.id.clone())).or_insert(0);
                if *counter >= 5 {
                    continue;
                }
                match dispatch(app, &item, &source, &rule).await {
                    Ok(action) => {
                        *counter += 1;
                        added_total += 1;
                        let items_seen = seen.entry(key.clone()).or_default();
                        items_seen.push(item_key);
                        if items_seen.len() > 300 {
                            let drop = items_seen.len() - 300;
                            items_seen.drain(0..drop);
                        }
                        recent.insert(
                            0,
                            FeedHit {
                                time: now_secs(),
                                feed: feed.name.clone(),
                                feed_id: feed.id.clone(),
                                title: item.title.clone(),
                                source: source.clone(),
                                rule: rule.name.clone(),
                                action,
                            },
                        );
                    }
                    Err(e) => {
                        errors.push(format!("{}: add failed ({e:#})", rule.name));
                    }
                }
            }
        }
    }
    recent.truncate(80);
    let status = if errors.is_empty() {
        format!("Checked {} feed(s), added {added_total} item(s)", data.feeds.len())
    } else {
        format!(
            "Checked {} feed(s), added {added_total}; errors: {}",
            data.feeds.len(),
            errors.join("; ")
        )
    };
    {
        let mut guard = app.feeds.lock().unwrap();
        guard.seen = seen;
        guard.recent = recent;
        guard.last_check = now_secs();
        guard.last_status = status.clone();
        save(app, &guard);
    }
    status
}

/// Background poller: runs feeds when enabled and due.
pub async fn poll_due(app: &Arc<App>) {
    let (enabled, due) = {
        let d = app.feeds.lock().unwrap();
        let interval = d.interval_mins.max(1) * 60;
        (
            d.enabled,
            d.last_check == 0 || now_secs().saturating_sub(d.last_check) >= interval,
        )
    };
    if enabled && due {
        let _ = tokio::time::timeout(Duration::from_secs(120), poll_feeds(app, false)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rss_and_atom() {
        let rss = r#"<rss><channel><item>
            <title>Show S01E02 1080p</title>
            <link>https://example.com/page</link>
            <enclosure url="https://example.com/file.torrent" type="application/x-bittorrent"/>
        </item><item><title>Show S01E01</title>
            <link>magnet:?xt=urn:btih:ABCDEF</link>
        </item></channel></rss>"#;
        let items = parse_feed(rss);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].source.as_deref(), Some("https://example.com/file.torrent"));
        assert_eq!(items[1].source.as_deref(), Some("magnet:?xt=urn:btih:ABCDEF"));

        let atom = r#"<feed><entry><title>Movie 2024</title>
            <link rel="alternate" href="https://example.com/movie.torrent"/>
            <id>tag:1</id></entry></feed>"#;
        let items = parse_feed(atom);
        assert_eq!(items[0].source.as_deref(), Some("https://example.com/movie.torrent"));
    }

    #[test]
    fn episode_keys_and_rules() {
        assert_eq!(item_key("Some.Show.S02E03.1080p", "new_only"), "s02e03");
        assert_eq!(item_key("Some Show 2x03", "new_only"), "s02e03");
        assert_eq!(item_key("Some Show - 12 [720p]", "new_only"), "some show|e12");
        assert_ne!(item_key("Some.Show.S02E03.1080p", "all"), item_key("Some.Show.S02E03.720p", "all"));
        let rule = FeedRule {
            id: "r".into(),
            name: "n".into(),
            include: "show 1080p".into(),
            exclude: "cam".into(),
            episodes: "new_only".into(),
            dest: None,
            dir: None,
            auto: true,
        };
        assert!(rule_matches("Some Show S01E01 1080p", &rule));
        assert!(!rule_matches("Some Show S01E01 1080p CAM", &rule));
        assert!(!rule_matches("Some Show S01E01 720p", &rule));
        let regex_rule = FeedRule { include: "/s\\d+e\\d+/".into(), ..rule };
        assert!(rule_matches("Show S01E02", &regex_rule));
        assert!(!rule_matches("Show Special", &regex_rule));
    }
}
