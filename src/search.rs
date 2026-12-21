use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::state::{now_secs, App};
use crate::util::now_millis;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SearchResult {
    pub provider: String,
    pub name: String,
    pub info_hash: String,
    pub magnet: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub seeders: u64,
    #[serde(default)]
    pub leechers: u64,
    #[serde(default)]
    pub published: u64,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub detail_url: Option<String>,
}

fn build_magnet(hash: &str, name: &str) -> String {
    let encoded: String = url::form_urlencoded::byte_serialize(name.as_bytes()).collect();
    format!(
        "magnet:?xt=urn:btih:{hash}&dn={encoded}&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce&tr=udp%3A%2F%2Fopen.demonii.com%3A1337%2Fannounce&tr=udp%3A%2F%2Ftracker.openbittorrent.com%3A6969%2Fannounce"
    )
}

fn clean_hash(s: &str) -> Option<String> {
    let h = s.trim();
    if (h.len() == 40 && h.chars().all(|c| c.is_ascii_hexdigit()))
        || (h.len() == 32 && h.chars().all(|c| c.is_ascii_alphanumeric()))
    {
        Some(h.to_ascii_lowercase())
    } else {
        None
    }
}

fn category_from_bucket(bucket: u64) -> &'static str {
    match bucket {
        1 => "music",
        2 => "movies",
        3 => "apps",
        4 => "games",
        5 => "adult",
        6 => "anime",
        7 => "games",
        9 => "books",
        _ => "other",
    }
}

fn parse_rfc3339_secs(s: &str) -> u64 {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|d| d.timestamp().max(0) as u64)
        .unwrap_or(0)
}

/// Knaben meta-search API (JSON).
async fn knaben(client: &reqwest::Client, query: &str, category: &str, limit: usize) -> Result<Vec<SearchResult>> {
    let mut body = json!({
        "query": query,
        "search_field": "title",
        "order_by": "seeders",
        "order_direction": "desc",
        "size": limit.min(100),
        "hide_unsafe": true,
        "hide_xxx": true,
    });
    if let Some(ids) = match category {
        "movies" => Some(vec![3000000u64]),
        "tv" => Some(vec![2000000u64]),
        "anime" => Some(vec![6000000u64]),
        "music" => Some(vec![1000000u64]),
        "apps" => Some(vec![4000000u64]),
        "games" => Some(vec![7000000u64]),
        "books" => Some(vec![9000000u64]),
        "other" => Some(vec![10000000u64]),
        _ => None,
    } {
        body["categories"] = json!(ids);
    }
    let resp = tokio::time::timeout(Duration::from_secs(8), async {
        let r = client
            .post("https://api.knaben.org/v1")
            .header(reqwest::header::USER_AGENT, "Harbor/0.3")
            .json(&body)
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(anyhow!("knaben HTTP {}", r.status()));
        }
        r.json::<Value>().await.map_err(|e| anyhow!("knaben json: {e}"))
    })
    .await
    .map_err(|_| anyhow!("knaben timed out"))??;
    let hits = resp.get("hits").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let mut out = Vec::new();
    for h in hits {
        let title = h.get("title").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let Some(hash) = h.get("hash").and_then(|v| v.as_str()).and_then(clean_hash) else { continue };
        if title.is_empty() {
            continue;
        }
        let magnet = h
            .get("magnetUrl")
            .and_then(|v| v.as_str())
            .filter(|m| m.starts_with("magnet:"))
            .map(|s| s.to_string())
            .unwrap_or_else(|| build_magnet(&hash, &title));
        let cat = h
            .get("categoryId")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_u64())
            .map(|id| category_from_bucket(id / 1000000))
            .unwrap_or("other");
        let date = h.get("date").and_then(|v| v.as_str()).map(parse_rfc3339_secs).unwrap_or(0);
        out.push(SearchResult {
            provider: "Knaben".into(),
            name: title,
            info_hash: hash,
            magnet,
            size_bytes: h.get("bytes").and_then(|v| v.as_u64()).unwrap_or(0),
            seeders: h.get("seeders").and_then(|v| v.as_u64()).unwrap_or(0),
            leechers: h.get("peers").and_then(|v| v.as_u64()).unwrap_or(0),
            published: date,
            category: cat.into(),
            detail_url: h.get("details").and_then(|v| v.as_str()).map(|s| s.to_string()),
        });
    }
    Ok(out)
}

/// The Pirate Bay via apibay.org JSON.
async fn tpb(client: &reqwest::Client, query: &str, category: &str, _limit: usize) -> Result<Vec<SearchResult>> {
    let cat: &str = match category {
        "music" => "100",
        "movies" | "tv" => "200",
        "apps" => "300",
        "games" => "400",
        "books" => "601",
        "other" => "600",
        _ => "0",
    };
    let u = format!(
        "https://apibay.org/q.php?q={}&cat={cat}",
        url::form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>()
    );
    let resp = tokio::time::timeout(Duration::from_secs(8), async {
        let r = client
            .get(&u)
            .header(reqwest::header::USER_AGENT, "Harbor/0.3")
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(anyhow!("tpb HTTP {}", r.status()));
        }
        r.json::<Value>().await.map_err(|e| anyhow!("tpb json: {e}"))
    })
    .await
    .map_err(|_| anyhow!("tpb timed out"))??;
    let rows = resp.as_array().cloned().unwrap_or_default();
    let mut out = Vec::new();
    for r in rows {
        let id = r.get("id").and_then(|v| v.as_str()).unwrap_or("0");
        if id == "0" {
            continue;
        }
        let name = r.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let Some(hash) = r.get("info_hash").and_then(|v| v.as_str()).and_then(clean_hash) else { continue };
        if name.is_empty() {
            continue;
        }
        let code: u64 = r.get("category").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0);
        let group = code / 100;
        let cat = match group {
            1 => "music",
            2 => {
                if code == 205 || code == 208 {
                    "tv"
                } else {
                    "movies"
                }
            }
            3 => "apps",
            4 => "games",
            5 => "adult",
            _ if code == 601 => "books",
            _ => "other",
        };
        out.push(SearchResult {
            provider: "TPB".into(),
            name: name.clone(),
            info_hash: hash.clone(),
            magnet: build_magnet(&hash, &name),
            size_bytes: r.get("size").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0),
            seeders: r.get("seeders").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0),
            leechers: r.get("leechers").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0),
            published: r.get("added").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0),
            category: cat.into(),
            detail_url: Some(format!("https://thepiratebay.org/description.php?id={id}")),
        });
    }
    Ok(out)
}

/// Torrents-CSV (JSON).
async fn torrents_csv(client: &reqwest::Client, query: &str, _category: &str, limit: usize) -> Result<Vec<SearchResult>> {
    let u = format!(
        "https://torrents-csv.com/service/search?q={}&size={}",
        url::form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>(),
        limit.min(100)
    );
    let resp = tokio::time::timeout(Duration::from_secs(8), async {
        let r = client
            .get(&u)
            .header(reqwest::header::USER_AGENT, "Harbor/0.3")
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(anyhow!("torrents-csv HTTP {}", r.status()));
        }
        r.json::<Value>().await.map_err(|e| anyhow!("torrents-csv json: {e}"))
    })
    .await
    .map_err(|_| anyhow!("torrents-csv timed out"))??;
    let rows = resp.get("torrents").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let mut out = Vec::new();
    for r in rows {
        let name = r.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let Some(hash) = r.get("infohash").and_then(|v| v.as_str()).and_then(clean_hash) else { continue };
        if name.is_empty() {
            continue;
        }
        out.push(SearchResult {
            provider: "Torrents-CSV".into(),
            name: name.clone(),
            info_hash: hash.clone(),
            magnet: build_magnet(&hash, &name),
            size_bytes: r.get("size_bytes").and_then(|v| v.as_u64()).unwrap_or(0),
            seeders: r.get("seeders").and_then(|v| v.as_u64()).unwrap_or(0),
            leechers: r.get("leechers").and_then(|v| v.as_u64()).unwrap_or(0),
            published: r.get("created_unix").and_then(|v| v.as_u64()).unwrap_or(0),
            category: "other".into(),
            detail_url: None,
        });
    }
    Ok(out)
}

/// YTS movies API (JSON) - great for movie torrents with multiple qualities.
async fn yts(client: &reqwest::Client, query: &str, category: &str, limit: usize) -> Result<Vec<SearchResult>> {
    if !category.is_empty() && category != "movies" {
        return Ok(Vec::new());
    }
    let u = format!(
        "https://yts.mx/api/v2/list_movies.json?query_term={}&limit={}",
        url::form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>(),
        limit.min(20)
    );
    let resp = tokio::time::timeout(Duration::from_secs(8), async {
        let r = client
            .get(&u)
            .header(reqwest::header::USER_AGENT, "Harbor/0.3")
            .send()
            .await?;
        if !r.status().is_success() {
            return Err(anyhow!("yts HTTP {}", r.status()));
        }
        r.json::<Value>().await.map_err(|e| anyhow!("yts json: {e}"))
    })
    .await
    .map_err(|_| anyhow!("yts timed out"))??;
    let movies = resp
        .pointer("/data/movies")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    for m in movies {
        let title = m
            .get("title_long")
            .or_else(|| m.get("title"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let date = m.get("date_uploaded_unix").and_then(|v| v.as_u64()).unwrap_or(0);
        let page = m.get("url").and_then(|v| v.as_str()).map(|s| s.to_string());
        let torrents = m.get("torrents").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        for t in torrents {
            let Some(hash) = t.get("hash").and_then(|v| v.as_str()).and_then(clean_hash) else { continue };
            let quality = t.get("quality").and_then(|v| v.as_str()).unwrap_or("");
            let kind = t.get("type").and_then(|v| v.as_str()).unwrap_or("");
            let name = if quality.is_empty() { title.clone() } else { format!("{title} [{quality} {kind}]") };
            if title.is_empty() {
                continue;
            }
            out.push(SearchResult {
                provider: "YTS".into(),
                name: name.clone(),
                info_hash: hash.clone(),
                magnet: build_magnet(&hash, &name),
                size_bytes: t.get("size_bytes").and_then(|v| v.as_u64()).unwrap_or(0),
                seeders: t.get("seeds").and_then(|v| v.as_u64()).unwrap_or(0),
                leechers: t.get("peers").and_then(|v| v.as_u64()).unwrap_or(0),
                published: date,
                category: "movies".into(),
                detail_url: page.clone(),
            });
        }
    }
    Ok(out)
}

/// Search all providers concurrently and return merged, deduplicated results.
pub async fn search(client: &reqwest::Client, query: &str, category: &str, limit: usize) -> Vec<SearchResult> {
    let q = query.trim();
    if q.is_empty() {
        return Vec::new();
    }
    let (a, b, c, d) = tokio::join!(
        knaben(client, q, category, limit),
        tpb(client, q, category, limit),
        torrents_csv(client, q, category, limit),
        yts(client, q, category, limit),
    );
    let mut merged: HashMap<String, SearchResult> = HashMap::new();
    for res in [a, b, c, d] {
        if let Ok(list) = res {
            for r in list {
                let key = r.info_hash.clone();
                match merged.get(&key) {
                    Some(existing) if existing.seeders >= r.seeders => {}
                    _ => {
                        merged.insert(key, r);
                    }
                }
            }
        }
    }
    let mut out: Vec<SearchResult> = merged.into_values().collect();
    out.sort_by(|x, y| y.seeders.cmp(&x.seeders).then_with(|| y.published.cmp(&x.published)));
    out.truncate(limit);
    out
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Watch {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub resolution: String,
    #[serde(default)]
    pub must_contain: String,
    #[serde(default)]
    pub exclude: String,
    #[serde(default = "default_interval")]
    pub interval_mins: u64,
    #[serde(default)]
    pub dest: Option<String>,
    #[serde(default)]
    pub dir: Option<String>,
    #[serde(default)]
    pub seen: Vec<String>,
    #[serde(default)]
    pub primed: bool,
    #[serde(default)]
    pub last_checked: u64,
    #[serde(default)]
    pub last_status: String,
    #[serde(default)]
    pub last_matches: u64,
}

fn default_interval() -> u64 {
    60
}

pub fn load_watches(config_dir: &std::path::Path) -> Vec<Watch> {
    std::fs::read(config_dir.join("watches.json"))
        .ok()
        .and_then(|d| serde_json::from_slice::<Vec<Watch>>(&d).ok())
        .unwrap_or_default()
}

pub fn save_watches(app: &App, watches: &[Watch]) {
    if let Ok(data) = serde_json::to_vec_pretty(watches) {
        let _ = std::fs::write(app.config_dir.join("watches.json"), data);
    }
}

pub fn normalize_watches(watches: &mut [Watch]) {
    let stamp = now_millis();
    for (i, w) in watches.iter_mut().enumerate() {
        if w.id.trim().is_empty() {
            w.id = format!("w{stamp}{i}");
        }
        if w.interval_mins < 1 {
            w.interval_mins = 60;
        }
        w.query = w.query.trim().to_string();
    }
}

fn words_match(name_lower: &str, words: &str) -> bool {
    words
        .split_whitespace()
        .all(|w| name_lower.contains(&w.to_ascii_lowercase()))
}

fn words_any(name_lower: &str, words: &str) -> bool {
    words
        .split_whitespace()
        .any(|w| !w.is_empty() && name_lower.contains(&w.to_ascii_lowercase()))
}

fn filtered_results(watch: &Watch, results: Vec<SearchResult>) -> Vec<SearchResult> {
    let must = watch.must_contain.trim();
    let exclude = watch.exclude.trim();
    let res = watch.resolution.trim().to_ascii_lowercase();
    results
        .into_iter()
        .filter(|r| {
            let lower = r.name.to_ascii_lowercase();
            if !must.is_empty() && !words_match(&lower, must) {
                return false;
            }
            if !exclude.is_empty() && words_any(&lower, exclude) {
                return false;
            }
            if !res.is_empty() && !lower.contains(&res) {
                return false;
            }
            true
        })
        .collect()
}

pub(crate) async fn add_magnet_with_dest(app: &Arc<App>, magnet: &str, dest: Option<&str>) -> Result<()> {
    let before = if dest.is_some() {
        crate::torrent::list()
            .await
            .iter()
            .filter_map(|t| t.get("id").and_then(|v| v.as_u64()))
            .collect::<HashSet<u64>>()
    } else {
        HashSet::new()
    };
    let added = crate::torrent::add_magnet(app, magnet).await?;
    let Some(dest) = dest else { return Ok(()) };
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
    Ok(())
}

/// Run one watch check. First run records the current results silently;
/// later runs add unseen matching results as torrents.
pub async fn check_watch(app: &Arc<App>, watch: &mut Watch) -> Result<String> {
    let results = search(&app.http, &watch.query, &watch.category, 50).await;
    let matches = filtered_results(watch, results);
    let status;
    if !watch.primed {
        watch.seen = matches
            .iter()
            .map(|r| r.info_hash.clone())
            .take(400)
            .collect();
        watch.primed = true;
        watch.last_matches = matches.len() as u64;
        status = format!("Tracking {} current result(s)", matches.len());
    } else {
        let seen: HashSet<String> = watch.seen.iter().cloned().collect();
        let mut added = 0u64;
        let mut new_keys = Vec::new();
        for r in &matches {
            if seen.contains(&r.info_hash) || new_keys.contains(&r.info_hash) {
                continue;
            }
            if added >= 5 {
                break;
            }
            match add_magnet_with_dest(app, &r.magnet, watch.dest.as_deref()).await {
                Ok(()) => {
                    added += 1;
                    new_keys.push(r.info_hash.clone());
                }
                Err(e) => {
                    watch.last_status = format!("Add failed: {e:#}");
                }
            }
        }
        for k in new_keys {
            watch.seen.push(k);
        }
        if watch.seen.len() > 400 {
            let drop = watch.seen.len() - 400;
            watch.seen.drain(0..drop);
        }
        watch.last_matches = matches.len() as u64;
        status = if added > 0 {
            format!("Added {added} new download(s)")
        } else {
            format!("No new results ({} tracked)", matches.len())
        };
    }
    watch.last_checked = now_secs();
    watch.last_status = status.clone();
    Ok(status)
}

/// Check one watch by id and persist the result.
pub async fn check_watch_by_id(app: &Arc<App>, id: &str) -> Result<String> {
    let mut w = {
        let watches = app.watches.lock().unwrap();
        watches
            .iter()
            .find(|w| w.id == id)
            .cloned()
            .ok_or_else(|| anyhow!("watch not found"))?
    };
    let res = check_watch(app, &mut w).await;
    // Update only this watch so concurrent edits/additions are preserved.
    let snapshot = {
        let mut watches = app.watches.lock().unwrap();
        if let Some(slot) = watches.iter_mut().find(|x| x.id == id) {
            *slot = w;
        }
        watches.clone()
    };
    save_watches(app, &snapshot);
    res
}

/// Background poller: check watches whose interval has elapsed.
pub async fn poll_watches(app: &Arc<App>) {
    let now = now_secs();
    let snapshot = app.watches.lock().unwrap().clone();
    for mut w in snapshot {
        if !w.query.trim().is_empty()
            && (w.last_checked == 0 || now.saturating_sub(w.last_checked) >= w.interval_mins.saturating_mul(60))
        {
            let res = tokio::time::timeout(Duration::from_secs(45), async {
                let mut ww = w.clone();
                let r = check_watch(app, &mut ww).await;
                ww.last_checked = now_secs();
                w = ww;
                r
            })
            .await;
            let mut watches = app.watches.lock().unwrap();
            if let Some(idx) = watches.iter().position(|x| x.id == w.id) {
                if res.is_err() && w.last_status.is_empty() {
                    w.last_checked = now_secs();
                    w.last_status = "Check timed out".into();
                }
                watches[idx] = w.clone();
                let copy = watches.clone();
                drop(watches);
                save_watches(app, &copy);
            }
        }
    }
}
