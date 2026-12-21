use std::collections::HashMap;
use std::sync::Arc;

use chrono::{Datelike, Local};
use serde::{Deserialize, Serialize};

use crate::state::{now_secs, App, Status, Task};

/// One completed download recorded in the local history.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct HistoryEntry {
    pub id: u64,
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub path: Option<String>,
    pub size: u64,
    #[serde(default)]
    pub dir: String,
    #[serde(default)]
    pub dest: Option<String>,
    #[serde(default)]
    pub category: String,
    pub completed_at: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct DayStat {
    #[serde(default)]
    pub downloads: u64,
    #[serde(default)]
    pub bytes: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Stats {
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub total_downloads: u64,
    #[serde(default)]
    pub by_category: HashMap<String, u64>,
    #[serde(default)]
    pub category_counts: HashMap<String, u64>,
    #[serde(default)]
    pub daily: HashMap<String, DayStat>,
}

impl Stats {
    pub fn record(&mut self, size: u64, category: &str) {
        let cat = if category.is_empty() { "other" } else { category };
        self.total_bytes += size;
        self.total_downloads += 1;
        *self.by_category.entry(cat.to_string()).or_insert(0) += size;
        *self.category_counts.entry(cat.to_string()).or_insert(0) += 1;
        let now = Local::now();
        let day = format!("{:04}-{:02}-{:02}", now.year(), now.month(), now.day());
        let entry = self.daily.entry(day).or_default();
        entry.downloads += 1;
        entry.bytes += size;
    }
}

const HISTORY_CAP: usize = 500;

pub fn load(config_dir: &std::path::Path) -> (Vec<HistoryEntry>, Stats) {
    let history = std::fs::read(config_dir.join("history.json"))
        .ok()
        .and_then(|d| serde_json::from_slice::<Vec<HistoryEntry>>(&d).ok())
        .unwrap_or_default();
    let stats = std::fs::read(config_dir.join("stats.json"))
        .ok()
        .and_then(|d| serde_json::from_slice::<Stats>(&d).ok())
        .unwrap_or_default();
    (history, stats)
}

pub fn save_history(app: &App, history: &[HistoryEntry]) {
    if let Ok(data) = serde_json::to_vec(history) {
        let _ = std::fs::write(app.config_dir.join("history.json"), data);
    }
}

pub fn save_stats(app: &App, stats: &Stats) {
    if let Ok(data) = serde_json::to_vec_pretty(stats) {
        let _ = std::fs::write(app.config_dir.join("stats.json"), data);
    }
}

/// Record the successful completion of a task (history + stats).
pub fn record_complete(app: &Arc<App>, task: &Task, path: Option<&std::path::Path>) {
    let size = path
        .and_then(|p| std::fs::metadata(p).ok().map(|m| m.len()))
        .filter(|n| *n > 0)
        .unwrap_or_else(|| task.total.load(std::sync::atomic::Ordering::Relaxed));
    let name = task.name.lock().unwrap().clone();
    let category = task
        .category
        .lock()
        .unwrap()
        .clone();
    let category = if category.is_empty() {
        crate::sort::category_for(&name).to_string()
    } else {
        category
    };
    let entry = HistoryEntry {
        id: task.id,
        name,
        url: task.url.clone(),
        path: path
            .filter(|p| p.exists())
            .map(|p| p.to_string_lossy().to_string()),
        size,
        dir: task.dir.to_string_lossy().to_string(),
        dest: task.dest.clone(),
        category: category.clone(),
        completed_at: now_secs(),
    };
    {
        let mut history = app.history.lock().unwrap();
        history.retain(|h| h.id != entry.id || h.url != entry.url);
        history.insert(0, entry);
        history.truncate(HISTORY_CAP);
        save_history(app, &history);
    }
    {
        let mut stats = app.stats.lock().unwrap();
        stats.record(size, &category);
        save_stats(app, &stats);
    }
}

/// Health check across finished tasks: missing files or size mismatches.
pub fn verify_files(app: &Arc<App>) -> Vec<serde_json::Value> {
    let snapshot: Vec<Arc<Task>> = app.tasks.lock().unwrap().clone();
    let mut issues = Vec::new();
    for t in snapshot {
        if *t.status.lock().unwrap() != Status::Done {
            continue;
        }
        let name = t.name.lock().unwrap().clone();
        let path = t.path.lock().unwrap().clone();
        let expected = t.total.load(std::sync::atomic::Ordering::Relaxed);
        let (reason, actual, display) = match path {
            None if t.dest.is_some() => continue,
            None => ("missing path".to_string(), 0u64, String::new()),
            Some(p) => match std::fs::metadata(&p) {
                Err(_) => (
                    "file missing".to_string(),
                    0u64,
                    p.to_string_lossy().to_string(),
                ),
                Ok(m) => {
                    if expected > 0 && m.len() != expected {
                        (
                            format!("size mismatch (expected {expected} bytes)"),
                            m.len(),
                            p.to_string_lossy().to_string(),
                        )
                    } else {
                        continue;
                    }
                }
            },
        };
        issues.push(serde_json::json!({
            "id": t.id,
            "name": name,
            "path": display,
            "expected": expected,
            "actual": actual,
            "reason": reason,
        }));
    }
    issues
}
