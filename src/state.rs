use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde::{Deserialize, Serialize};

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Home directory on every platform (Windows has no $HOME).
pub fn home_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Queued,
    Downloading,
    Paused,
    /// Local download finished; the file is being transferred to its destination.
    Transferring,
    Done,
    Error,
}

fn default_dest_mode() -> String {
    "auto".to_string()
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Destination {
    pub name: String,
    pub host: String,
    pub path: String,
    #[serde(default)]
    pub proxy: String,
    /// Transfer strategy: "auto" (direct, then stream in parts, then push
    /// after download), "direct", "stream", or "push".
    #[serde(default = "default_dest_mode")]
    pub mode: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SavedFolder {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub dir: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(default)]
pub struct Settings {
    pub download_dir: String,
    pub connections: usize,
    pub max_concurrent: usize,
    pub port: u16,
    pub destinations: Vec<Destination>,
    pub default_dest: String,
    pub keep_local: bool,
    pub torrent_down_bps: Option<u64>,
    pub torrent_up_bps: Option<u64>,
    /// Sort finished downloads into category folders under download_dir.
    pub sort_enabled: bool,
    /// Custom folder names per category (votes/music/documents/archives/apps/images/other).
    pub sort_folders: HashMap<String, String>,
    /// Quick-access local folders shown in the add bar.
    pub saved_folders: Vec<SavedFolder>,
    /// Global HTTP download speed limit in bytes/s (None = unlimited).
    pub http_limit_bps: Option<u64>,
    /// Start new downloads only inside [schedule_start, schedule_end) (HH:MM).
    pub schedule_enabled: bool,
    pub schedule_start: String,
    pub schedule_end: String,
    /// Automatically retry failed downloads with backoff.
    pub auto_retry: bool,
    pub auto_retry_max: u32,
    /// UI theme ("dark" or "light") and accent color.
    pub theme: String,
    pub accent: String,
}

impl Default for Settings {
    fn default() -> Self {
        let home = home_dir();
        Settings {
            download_dir: home.join("Downloads").join("Harbor").to_string_lossy().to_string(),
            connections: 8,
            max_concurrent: 3,
            port: 8484,
            destinations: vec![Destination {
                name: "nas".into(),
                host: "jidu".into(),
                path: "/mnt/usb/downloads".into(),
                proxy: "nc -x 127.0.0.1:1055 %h %p".into(),
                mode: "auto".into(),
            }],
            default_dest: String::new(),
            keep_local: true,
            torrent_down_bps: None,
            torrent_up_bps: None,
            sort_enabled: false,
            sort_folders: HashMap::new(),
            saved_folders: Vec::new(),
            http_limit_bps: None,
            schedule_enabled: false,
            schedule_start: "00:00".into(),
            schedule_end: "23:59".into(),
            auto_retry: true,
            auto_retry_max: 3,
            theme: "dark".into(),
            accent: "#3cc8f0".into(),
        }
    }
}

pub struct Task {
    pub id: u64,
    pub url: String,
    pub name: Mutex<String>,
    pub dir: PathBuf,
    pub dest: Option<String>,
    pub total: AtomicU64,
    pub downloaded: AtomicU64,
    pub prev: AtomicU64,
    pub speed: AtomicU64,
    pub status: Mutex<Status>,
    pub error: Mutex<Option<String>>,
    pub note: Mutex<Option<String>>,
    pub paused: AtomicBool,
    pub cancelled: AtomicBool,
    pub running: AtomicBool,
    pub part: Mutex<Option<PathBuf>>,
    /// Final file path once the download completes (for reveal/delete).
    pub path: Mutex<Option<PathBuf>>,
    /// Transfer progress (bytes sent to the destination / total to send).
    pub transfer_done: Arc<AtomicU64>,
    pub transfer_total: AtomicU64,
    pub added: u64,
    /// Auto-sort category (videos, music, ...).
    pub category: Mutex<String>,
    /// Number of automatic retries attempted so far.
    pub retries: AtomicU32,
    /// Earliest unix time to retry a failed download (0 = no pending delay).
    pub retry_at: AtomicU64,
}

impl Task {
    pub fn new(id: u64, url: String, dir: PathBuf, name: String, dest: Option<String>) -> Self {
        Task {
            id,
            url,
            name: Mutex::new(name),
            dir,
            dest,
            total: AtomicU64::new(0),
            downloaded: AtomicU64::new(0),
            prev: AtomicU64::new(0),
            speed: AtomicU64::new(0),
            status: Mutex::new(Status::Queued),
            error: Mutex::new(None),
            note: Mutex::new(None),
            paused: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            running: AtomicBool::new(false),
            part: Mutex::new(None),
            path: Mutex::new(None),
            transfer_done: Arc::new(AtomicU64::new(0)),
            transfer_total: AtomicU64::new(0),
            added: now_secs(),
            category: Mutex::new(String::new()),
            retries: AtomicU32::new(0),
            retry_at: AtomicU64::new(0),
        }
    }

    pub fn view(&self) -> TaskView {
        TaskView {
            id: self.id,
            name: self.name.lock().unwrap().clone(),
            url: self.url.clone(),
            dir: self.dir.to_string_lossy().to_string(),
            total: self.total.load(Ordering::Relaxed),
            downloaded: self.downloaded.load(Ordering::Relaxed),
            status: *self.status.lock().unwrap(),
            error: self.error.lock().unwrap().clone(),
            note: self.note.lock().unwrap().clone(),
            speed: self.speed.load(Ordering::Relaxed),
            added: self.added,
            dest: self.dest.clone(),
            path: self
                .path
                .lock()
                .unwrap()
                .as_ref()
                .map(|p| p.to_string_lossy().to_string()),
            transfer_done: self.transfer_done.load(Ordering::Relaxed),
            transfer_total: self.transfer_total.load(Ordering::Relaxed),
            category: self.category.lock().unwrap().clone(),
            retries: self.retries.load(Ordering::Relaxed),
            retry_at: self.retry_at.load(Ordering::Relaxed),
        }
    }
}

/// Where a torrent should be pushed once rqbit reports it finished.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct TorrentDest {
    pub dest: String,
    pub attempted: bool,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Serialize, Clone)]
pub struct TaskView {
    pub id: u64,
    pub name: String,
    pub url: String,
    pub dir: String,
    pub dest: Option<String>,
    pub total: u64,
    pub downloaded: u64,
    pub status: Status,
    pub error: Option<String>,
    pub note: Option<String>,
    pub speed: u64,
    pub added: u64,
    pub path: Option<String>,
    pub transfer_done: u64,
    pub transfer_total: u64,
    pub category: String,
    pub retries: u32,
    pub retry_at: u64,
}

#[derive(Serialize, Deserialize)]
pub struct PersistedTask {
    pub id: u64,
    pub url: String,
    pub name: String,
    pub dir: String,
    #[serde(default)]
    pub dest: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    pub total: u64,
    pub status: Status,
    pub added: u64,
    #[serde(default)]
    pub category: String,
}

pub struct App {
    pub tasks: Mutex<Vec<std::sync::Arc<Task>>>,
    pub settings: Mutex<Settings>,
    pub http: reqwest::Client,
    pub next_id: AtomicU64,
    pub active: AtomicUsize,
    pub config_dir: PathBuf,
    pub torrent_dests: Mutex<HashMap<u64, TorrentDest>>,
    /// Live per-torrent transfer counters (runtime only, not persisted).
    pub torrent_transfer: Mutex<HashMap<u64, Arc<AtomicU64>>>,
    pub history: Mutex<Vec<crate::history::HistoryEntry>>,
    pub stats: Mutex<crate::history::Stats>,
    pub feeds: Mutex<crate::feeds::FeedsData>,
    pub feeds_lock: tokio::sync::Mutex<()>,
    pub watches: Mutex<Vec<crate::search::Watch>>,
}

impl App {
    pub fn load() -> Result<std::sync::Arc<App>> {
        let config_dir = home_dir().join(".config").join("harbor");
        std::fs::create_dir_all(&config_dir)?;

        let settings: Settings = std::fs::read(config_dir.join("config.json"))
            .ok()
            .and_then(|d| serde_json::from_slice(&d).ok())
            .unwrap_or_default();
        std::fs::create_dir_all(&settings.download_dir).ok();

        let http = reqwest::Client::builder()
            .user_agent("Harbor/0.1")
            .connect_timeout(std::time::Duration::from_secs(20))
            .build()?;

        let torrent_dests: HashMap<u64, TorrentDest> = std::fs::read(config_dir.join("torrent_dests.json"))
            .ok()
            .and_then(|d| serde_json::from_slice(&d).ok())
            .unwrap_or_default();

        let (history, stats) = crate::history::load(&config_dir);
        let feeds = crate::feeds::load(&config_dir);
        let watches = crate::search::load_watches(&config_dir);

        let app = App {
            tasks: Mutex::new(Vec::new()),
            settings: Mutex::new(settings),
            http,
            next_id: AtomicU64::new(1),
            active: AtomicUsize::new(0),
            config_dir,
            torrent_dests: Mutex::new(torrent_dests),
            torrent_transfer: Mutex::new(HashMap::new()),
            history: Mutex::new(history),
            stats: Mutex::new(stats),
            feeds: Mutex::new(feeds),
            feeds_lock: tokio::sync::Mutex::new(()),
            watches: Mutex::new(watches),
        };

        let mut max_id = 0u64;
        if let Ok(data) = std::fs::read(app.config_dir.join("state.json")) {
            if let Ok(list) = serde_json::from_slice::<Vec<PersistedTask>>(&data) {
                let mut tasks = app.tasks.lock().unwrap();
                for p in list {
                    max_id = max_id.max(p.id);
                    let mut task =
                        Task::new(p.id, p.url, PathBuf::from(p.dir), p.name, p.dest);
                    task.total.store(p.total, Ordering::Relaxed);
                    if let Some(path) = &p.path {
                        *task.path.lock().unwrap() = Some(PathBuf::from(path));
                    }
                    task.added = p.added;
                    *task.category.lock().unwrap() = p.category.clone();
                    // Auto-resume: anything unfinished goes back in the queue.
                    let status = match p.status {
                        Status::Done => Status::Done,
                        Status::Error => Status::Error,
                        Status::Paused => Status::Paused,
                        _ => Status::Queued,
                    };
                    *task.status.lock().unwrap() = status;
                    if status == Status::Done {
                        task.downloaded.store(p.total, Ordering::Relaxed);
                    }
                    tasks.push(std::sync::Arc::new(task));
                }
            }
        }
        app.next_id.store(max_id + 1, Ordering::SeqCst);

        // Auto-resume queued downloads right away.
        let arc = std::sync::Arc::new(app);
        crate::download::schedule(&arc);
        Ok(arc)
    }

    /// Add an HTTP download, applying auto-sort when no explicit folder was given.
    pub fn add_task_named(
        &self,
        url: &str,
        dir: Option<String>,
        dest: Option<String>,
        name: Option<String>,
        category: &str,
    ) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let settings = self.settings.lock().unwrap().clone();
        let guessed = name
            .clone()
            .filter(|n| !n.trim().is_empty())
            .or_else(|| crate::download::name_from_url(url))
            .unwrap_or_default();
        let cat = if !category.trim().is_empty() {
            category.trim().to_string()
        } else {
            crate::sort::category_for(&guessed).to_string()
        };
        let dir = match dir.filter(|d| !d.trim().is_empty()) {
            Some(d) => PathBuf::from(d),
            None => {
                if settings.sort_enabled {
                    crate::sort::sorted_dir(&settings, &guessed)
                } else {
                    PathBuf::from(&settings.download_dir)
                }
            }
        };
        std::fs::create_dir_all(&dir).ok();
        let task = Task::new(id, url.to_string(), dir, guessed, dest);
        *task.category.lock().unwrap() = cat;
        self.tasks.lock().unwrap().push(std::sync::Arc::new(task));
        id
    }

    pub fn set_torrent_dest(&self, id: u64, dest: String) {
        {
            let mut map = self.torrent_dests.lock().unwrap();
            map.insert(
                id,
                TorrentDest {
                    dest,
                    attempted: false,
                    note: None,
                },
            );
        }
        self.save_torrent_dests();
    }

    pub fn save_torrent_dests(&self) {
        let map = self.torrent_dests.lock().unwrap().clone();
        if let Ok(data) = serde_json::to_vec(&map) {
            let _ = std::fs::write(self.config_dir.join("torrent_dests.json"), data);
        }
    }

    pub fn save_settings(&self) {
        let s = self.settings.lock().unwrap().clone();
        if let Ok(data) = serde_json::to_vec_pretty(&s) {
            let _ = std::fs::write(self.config_dir.join("config.json"), data);
        }
    }

    pub fn save_state(&self) {
        let snapshot: Vec<std::sync::Arc<Task>> = self.tasks.lock().unwrap().clone();
        let list: Vec<PersistedTask> = snapshot
            .iter()
            .map(|t| PersistedTask {
                id: t.id,
                url: t.url.clone(),
                name: t.name.lock().unwrap().clone(),
                dir: t.dir.to_string_lossy().to_string(),
                dest: t.dest.clone(),
                path: t
                    .path
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|p| p.to_string_lossy().to_string()),
                total: t.total.load(Ordering::Relaxed),
                status: *t.status.lock().unwrap(),
                added: t.added,
                category: t.category.lock().unwrap().clone(),
            })
            .collect();
        if let Ok(data) = serde_json::to_vec(&list) {
            let _ = std::fs::write(self.config_dir.join("state.json"), data);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_config_gets_new_defaults() {
        let old = r##"{
            "download_dir": "/tmp/harbor-dl",
            "connections": 8,
            "max_concurrent": 3,
            "port": 8484,
            "destinations": [],
            "default_dest": "",
            "keep_local": true
        }"##;
        let s: Settings = serde_json::from_str(old).unwrap();
        assert!(s.auto_retry);
        assert_eq!(s.auto_retry_max, 3);
        assert!(!s.sort_enabled);
        assert!(!s.schedule_enabled);
        assert_eq!(s.schedule_start, "00:00");
        assert_eq!(s.schedule_end, "23:59");
        assert_eq!(s.theme, "dark");
        assert_eq!(s.accent, "#3cc8f0");
        assert_eq!(s.http_limit_bps, None);

        let explicit = r##"{
            "download_dir": "/tmp/harbor-dl",
            "auto_retry": false,
            "auto_retry_max": 1,
            "sort_enabled": true,
            "schedule_enabled": true,
            "schedule_start": "01:30",
            "schedule_end": "06:00",
            "theme": "light",
            "accent": "#ff00aa",
            "http_limit_bps": 12345
        }"##;
        let s: Settings = serde_json::from_str(explicit).unwrap();
        assert!(!s.auto_retry);
        assert_eq!(s.auto_retry_max, 1);
        assert!(s.sort_enabled);
        assert!(s.schedule_enabled);
        assert_eq!(s.schedule_start, "01:30");
        assert_eq!(s.schedule_end, "06:00");
        assert_eq!(s.theme, "light");
        assert_eq!(s.accent, "#ff00aa");
        assert_eq!(s.http_limit_bps, Some(12345));
    }
}
