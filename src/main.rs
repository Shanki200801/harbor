mod download;
mod feeds;
mod history;
mod push;
mod search;
mod share;
mod sort;
mod state;
mod subtitles;
mod torrent;
mod util;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use axum::body::Body;
use axum::extract::{Path as AxPath, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use state::{App, Settings, Status, TaskView};

fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/state", get(api_state))
        .route("/api/add", post(api_add))
        .route("/api/settings", post(api_settings))
        .route("/api/task/:id/:action", post(api_task))
        .route("/api/torrent", post(api_torrent))
        .route("/api/torrent/:id/:action", post(api_torrent_action))
        .route("/api/dest/test", post(api_dest_test))
        .route("/api/reveal", post(api_reveal))
        .route("/api/search", post(api_search))
        .route("/api/feeds", post(api_feeds))
        .route("/api/feeds/check", post(api_feeds_check))
        .route("/api/watches", post(api_watches))
        .route("/api/watches/check", post(api_watch_check))
        .route("/api/subtitles/search", post(api_subtitles_search))
        .route("/api/subtitles/download", post(api_subtitles_download))
        .route("/api/verify", post(api_verify))
        .route("/api/backup", get(api_backup))
        .route("/api/restore", post(api_restore))
        .route("/api/torrent/:id/detail", get(api_torrent_detail))
        .route("/api/torrent/:id/stream/:idx", get(api_torrent_stream))
        .with_state(app)
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../ui/index.html"))
}

async fn api_state(State(app): State<Arc<App>>) -> Json<Value> {
    let snapshot: Vec<Arc<state::Task>> = app.tasks.lock().unwrap().clone();
    let tasks: Vec<TaskView> = snapshot.iter().map(|t| t.view()).collect();
    let settings = app.settings.lock().unwrap().clone();
    let global: u64 = tasks.iter().map(|t| t.speed).sum();
    let active = tasks
        .iter()
        .filter(|t| t.status == Status::Downloading)
        .count();
    let mut torrents = torrent::list().await;
    // Push finished torrents that were added with a destination (once).
    let mut to_push: Vec<(u64, String)> = Vec::new();
    {
        let mut map = app.torrent_dests.lock().unwrap();
        for t in &torrents {
            let (Some(id), Some(true)) = (
                t.get("id").and_then(|v| v.as_u64()),
                t.get("finished").and_then(|v| v.as_bool()),
            ) else {
                continue;
            };
            if let Some(e) = map.get_mut(&id) {
                if !e.attempted {
                    e.attempted = true;
                    to_push.push((id, e.dest.clone()));
                }
            }
        }
    }
    if !to_push.is_empty() {
        app.save_torrent_dests();
    }
    for (id, dest) in to_push {
        let app2 = app.clone();
        let counter = Arc::new(AtomicU64::new(0));
        app.torrent_transfer
            .lock()
            .unwrap()
            .insert(id, counter.clone());
        tokio::spawn(async move {
            let note = push_torrent_files(&app2, id, &dest, counter).await;
            {
                let mut map = app2.torrent_dests.lock().unwrap();
                if let Some(e) = map.get_mut(&id) {
                    e.note = Some(note);
                }
            }
            app2.save_torrent_dests();
            app2.torrent_transfer.lock().unwrap().remove(&id);
        });
    }
    // Surface each torrent's destination / push outcome to the UI.
    {
        let map = app.torrent_dests.lock().unwrap();
        for t in torrents.iter_mut() {
            if let Some(id) = t.get("id").and_then(|v| v.as_u64()) {
                if let Some(e) = map.get(&id) {
                    if let Some(obj) = t.as_object_mut() {
                        obj.insert("dest".into(), json!(e.dest));
                        if let Some(n) = &e.note {
                            obj.insert("push_note".into(), json!(n));
                        }
                    }
                }
            }
        }
    }
    // Live transfer progress for torrents being pushed to their destination.
    {
        let counters = app.torrent_transfer.lock().unwrap();
        for t in torrents.iter_mut() {
            let Some(id) = t.get("id").and_then(|v| v.as_u64()) else {
                continue;
            };
            let total: u64 = t
                .get("files")
                .and_then(|v| v.as_array())
                .map(|files| {
                    files
                        .iter()
                        .filter(|f| {
                            f.pointer("/attributes/padding")
                                .and_then(|v| v.as_bool())
                                != Some(true)
                        })
                        .filter_map(|f| f.get("length").and_then(|v| v.as_u64()))
                        .sum()
                })
                .unwrap_or(0);
            let mut done = counters
                .get(&id)
                .map(|c| c.load(Ordering::Relaxed))
                .unwrap_or(0);
            if let Some(note) = t.get("push_note").and_then(|v| v.as_str()) {
                if !note.starts_with("Push failed") {
                    done = total;
                }
            }
            if let Some(obj) = t.as_object_mut() {
                obj.insert("transfer_total".into(), json!(total));
                obj.insert("transfer_done".into(), json!(done));
            }
        }
    }
    let schedule_active = download::schedule_allowed(&settings);
    let feeds_data = app.feeds.lock().unwrap().clone();
    let watches = app.watches.lock().unwrap().clone();
    let history_list: Vec<history::HistoryEntry> = app
        .history
        .lock()
        .unwrap()
        .iter()
        .take(150)
        .cloned()
        .collect();
    let stats = app.stats.lock().unwrap().clone();
    Json(json!({
        "tasks": tasks,
        "settings": settings,
        "globalSpeed": global,
        "active": active,
        "torrents": torrents,
        "feeds": feeds_data,
        "watches": watches,
        "history": history_list,
        "stats": stats,
        "schedule_active": schedule_active,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

#[derive(Deserialize)]
struct AddReq {
    urls: Vec<String>,
    dir: Option<String>,
    dest: Option<String>,
    #[serde(default)]
    force: bool,
}

async fn api_add(State(app): State<Arc<App>>, Json(req): Json<AddReq>) -> Json<Value> {
    // Duplicate detection: refuse the batch if any URL is already queued,
    // downloaded, or in history, unless the caller confirms with force=true.
    if !req.force {
        let snapshot: Vec<Arc<state::Task>> = app.tasks.lock().unwrap().clone();
        let mut known: HashSet<String> = snapshot
            .iter()
            .filter(|t| *t.status.lock().unwrap() != Status::Error)
            .map(|t| t.url.clone())
            .collect();
        for h in app.history.lock().unwrap().iter() {
            known.insert(h.url.clone());
        }
        let mut dupes: Vec<String> = Vec::new();
        for raw in &req.urls {
            let u = raw.trim();
            if u.is_empty() || u.starts_with("magnet:") {
                continue;
            }
            if known.contains(u) && !dupes.iter().any(|d| d == u) {
                dupes.push(u.to_string());
            }
        }
        if !dupes.is_empty() {
            return Json(json!({ "added": [], "errors": [], "duplicates": dupes }));
        }
    }

    let mut added = Vec::new();
    let mut errors = Vec::new();
    let mut resolved = Vec::new();
    for raw in req.urls {
        let url = raw.trim().to_string();
        if url.is_empty() {
            continue;
        }
        if url.starts_with("magnet:") {
            let before = if req.dest.is_some() {
                torrent_ids().await
            } else {
                HashSet::new()
            };
            match torrent::add_magnet(&app, &url).await {
                Ok(v) => {
                    note_torrent_dest(&app, &v, &before, &req.dest).await;
                    added.push("torrent".to_string())
                }
                Err(e) => errors.push(format!("{e:#}")),
            }
        } else if share::is_share_link(&url) {
            match share::resolve(&app.http, &url).await {
                Ok(res) => {
                    let cat = res
                        .name
                        .as_deref()
                        .map(sort::category_for)
                        .unwrap_or("");
                    let id = app.add_task_named(
                        &res.url,
                        req.dir.clone(),
                        req.dest.clone(),
                        res.name.clone(),
                        cat,
                    );
                    resolved.push(json!({
                        "from": url,
                        "to": res.url,
                        "kind": res.kind,
                        "name": res.name,
                    }));
                    added.push(id.to_string());
                }
                Err(e) => errors.push(format!("{e:#}")),
            }
        } else {
            let id = app.add_task_named(&url, req.dir.clone(), req.dest.clone(), None, "");
            added.push(id.to_string());
        }
    }
    download::schedule(&app);
    app.save_state();
    Json(json!({ "added": added, "errors": errors, "resolved": resolved }))
}

async fn api_settings(
    State(app): State<Arc<App>>,
    Json(new): Json<Settings>,
) -> Json<Value> {
    {
        let mut s = app.settings.lock().unwrap();
        *s = new;
        std::fs::create_dir_all(&s.download_dir).ok();
    }
    app.save_settings();
    torrent::apply_limits(&app).await;
    download::schedule(&app);
    Json(json!({ "ok": true, "settings": app.settings.lock().unwrap().clone() }))
}

async fn api_task(
    State(app): State<Arc<App>>,
    AxPath((id, action)): AxPath<(u64, String)>,
) -> Json<Value> {
    let snapshot: Vec<Arc<state::Task>> = app.tasks.lock().unwrap().clone();
    let Some(task) = snapshot.into_iter().find(|t| t.id == id) else {
        return Json(json!({ "ok": false, "error": "not found" }));
    };
    let status = *task.status.lock().unwrap();
    match action.as_str() {
        "pause" => {
            task.paused.store(true, Ordering::SeqCst);
            if matches!(status, Status::Queued | Status::Downloading) {
                // Running workers notice the flag and settle into Paused.
                // A queued task that never started can be marked directly.
                if !task.running.load(Ordering::SeqCst) {
                    *task.status.lock().unwrap() = Status::Paused;
                }
            }
        }
        "resume" => {
            task.paused.store(false, Ordering::SeqCst);
            task.cancelled.store(false, Ordering::SeqCst);
            task.retry_at.store(0, Ordering::SeqCst);
            if matches!(status, Status::Paused | Status::Error) {
                *task.error.lock().unwrap() = None;
                *task.status.lock().unwrap() = Status::Queued;
            }
        }
        "retry" => {
            task.paused.store(false, Ordering::SeqCst);
            task.cancelled.store(false, Ordering::SeqCst);
            task.retry_at.store(0, Ordering::SeqCst);
            task.retries.store(0, Ordering::SeqCst);
            if matches!(status, Status::Error | Status::Paused) {
                *task.error.lock().unwrap() = None;
                task.downloaded.store(0, Ordering::SeqCst);
                task.prev.store(0, Ordering::SeqCst);
                *task.status.lock().unwrap() = Status::Queued;
            }
        }
        "redownload" => {
            if !task.running.load(Ordering::SeqCst) {
                if let Some(p) = task.path.lock().unwrap().take() {
                    let _ = std::fs::remove_file(&p);
                }
                if let Some(part) = task.part.lock().unwrap().take() {
                    let _ = std::fs::remove_file(&part);
                    let _ = std::fs::remove_file(format!("{}.json", part.to_string_lossy()));
                }
                task.paused.store(false, Ordering::SeqCst);
                task.cancelled.store(false, Ordering::SeqCst);
                task.retry_at.store(0, Ordering::SeqCst);
                task.retries.store(0, Ordering::SeqCst);
                task.downloaded.store(0, Ordering::SeqCst);
                task.prev.store(0, Ordering::SeqCst);
                *task.error.lock().unwrap() = None;
                *task.note.lock().unwrap() = None;
                *task.status.lock().unwrap() = Status::Queued;
            }
        }
        "cancel" => {
            task.cancelled.store(true, Ordering::SeqCst);
            task.paused.store(true, Ordering::SeqCst);
            if !task.running.load(Ordering::SeqCst) {
                download::cleanup(&app, &task);
            }
        }
        // Delete the finished local file together with the task entry.
        // (A pushed copy on a destination is not touched.)
        "delete" => {
            if !task.running.load(Ordering::SeqCst) {
                let path = task.path.lock().unwrap().clone();
                if let Some(p) = path {
                    let _ = std::fs::remove_file(&p);
                }
                download::cleanup(&app, &task);
            }
        }
        _ => {}
    }
    download::schedule(&app);
    app.save_state();
    Json(json!({ "ok": true }))
}

#[derive(Deserialize)]
struct TorrentReq {
    magnet: Option<String>,
    torrent_b64: Option<String>,
    dest: Option<String>,
}

fn b64_decode(s: &str) -> Option<Vec<u8>> {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::new();
    let mut buf = 0u32;
    let mut bits = 0u32;
    for c in s.bytes() {
        if c == b'=' {
            break;
        }
        let v = T.iter().position(|&t| t == c)? as u32;
        buf = (buf << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Some(out)
}

async fn torrent_ids() -> HashSet<u64> {
    torrent::list()
        .await
        .iter()
        .filter_map(|t| t.get("id").and_then(|v| v.as_u64()))
        .collect()
}

/// Remember which destination a newly added torrent should push to on completion.
async fn note_torrent_dest(app: &Arc<App>, result: &Value, before: &HashSet<u64>, dest: &Option<String>) {
    let Some(dest) = dest else { return };
    let mut id = result.get("id").and_then(|v| v.as_u64());
    if id.is_none() {
        id = torrent_ids().await.into_iter().find(|i| !before.contains(i));
    }
    if let Some(id) = id {
        app.set_torrent_dest(id, dest.clone());
    }
}

/// Push every file of a finished torrent to its destination; returns the note to show.
async fn push_torrent_files(
    app: &Arc<App>,
    id: u64,
    dest: &str,
    counter: Arc<AtomicU64>,
) -> String {
    match push_torrent_files_inner(app, id, dest, counter).await {
        Ok(note) => note,
        Err(e) => format!("Push failed: {e:#}"),
    }
}

async fn push_torrent_files_inner(
    app: &Arc<App>,
    id: u64,
    dest: &str,
    counter: Arc<AtomicU64>,
) -> Result<String> {
    let torrents = torrent::list().await;
    let t = torrents
        .iter()
        .find(|t| t.get("id").and_then(|v| v.as_u64()) == Some(id))
        .ok_or_else(|| anyhow::anyhow!("torrent {id} not found"))?;
    let folder = t
        .get("output_folder")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let name = t
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("torrent")
        .to_string();
    let dest_cfg = app
        .settings
        .lock()
        .unwrap()
        .destinations
        .iter()
        .find(|d| d.name == dest)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("destination '{dest}' not found"))?;
    let files: Vec<Value> = t
        .get("files")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let multi = files.iter().filter(|f| f.pointer("/attributes/padding").and_then(|v| v.as_bool()) != Some(true)).count() > 1;
    let remote_dir = if multi {
        format!("{}/{}", dest_cfg.path.trim_end_matches('/'), name)
    } else {
        dest_cfg.path.clone()
    };
    let mut notes = Vec::new();
    if files.is_empty() {
        let path = PathBuf::from(&folder).join(&name);
        notes.push(
            push::push_to(app, &path, dest, &remote_dir, Some(counter.clone())).await?,
        );
    } else {
        for f in &files {
            if f.pointer("/attributes/padding").and_then(|v| v.as_bool()) == Some(true) {
                continue;
            }
            let rel = f
                .get("components")
                .and_then(|v| v.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|c| c.as_str())
                        .collect::<Vec<_>>()
                        .join("/")
                })
                .filter(|s| !s.is_empty())
                .or_else(|| f.get("name").and_then(|v| v.as_str()).map(|s| s.to_string()))
                .unwrap_or_default();
            if rel.is_empty() {
                continue;
            }
            let path = PathBuf::from(&folder).join(&rel);
            notes.push(
                push::push_to(app, &path, dest, &remote_dir, Some(counter.clone())).await?,
            );
        }
    }
    if notes.is_empty() {
        anyhow::bail!("torrent {id} has no files to push");
    }
    Ok(notes.join(" · "))
}

async fn api_torrent(State(app): State<Arc<App>>, Json(req): Json<TorrentReq>) -> Json<Value> {
    let before = if req.dest.is_some() {
        torrent_ids().await
    } else {
        HashSet::new()
    };
    let result = if let Some(magnet) = req.magnet {
        torrent::add_magnet(&app, &magnet).await
    } else if let Some(b64) = req.torrent_b64 {
        match b64_decode(&b64) {
            Some(bytes) => torrent::add_file(&app, bytes).await,
            None => Err(anyhow::anyhow!("invalid torrent data")),
        }
    } else {
        Err(anyhow::anyhow!("nothing to add"))
    };
    match result {
        Ok(v) => {
            note_torrent_dest(&app, &v, &before, &req.dest).await;
            Json(json!({ "ok": true, "result": v }))
        }
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}

async fn api_torrent_action(
    State(app): State<Arc<App>>,
    AxPath((id, action)): AxPath<(String, String)>,
    Json(body): Json<Value>,
) -> Json<Value> {
    if action == "update_only_files" {
        let only_files: Vec<u64> = body
            .get("only_files")
            .and_then(|v| v.as_array())
            .map(|a| a.iter().filter_map(|x| x.as_u64()).collect())
            .unwrap_or_default();
        return match torrent::update_only_files(&app, &id, only_files).await {
            Ok(v) => Json(json!({ "ok": true, "result": v })),
            Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
        };
    }
    let rq_action = match action.as_str() {
        "resume" => "start",
        other => other,
    };
    match torrent::action(&app, &id, rq_action).await {
        Ok(v) => {
            if matches!(action.as_str(), "delete" | "forget") {
                if let Ok(id_num) = id.parse::<u64>() {
                    {
                        let mut map = app.torrent_dests.lock().unwrap();
                        map.remove(&id_num);
                    }
                    app.save_torrent_dests();
                }
            }
            Json(json!({ "ok": true, "result": v }))
        }
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}

#[derive(Deserialize)]
struct RevealReq {
    kind: String,
    id: u64,
}

async fn api_reveal(State(app): State<Arc<App>>, Json(req): Json<RevealReq>) -> Json<Value> {
    let target: Option<(PathBuf, Option<PathBuf>)> = match req.kind.as_str() {
        "task" => {
            let snapshot: Vec<Arc<state::Task>> = app.tasks.lock().unwrap().clone();
            snapshot.iter().find(|t| t.id == req.id).map(|t| {
                let file = t
                    .path
                    .lock()
                    .unwrap()
                    .clone()
                    .filter(|p| p.exists())
                    .or_else(|| {
                        let c = t.dir.join(t.name.lock().unwrap().clone());
                        if c.exists() {
                            Some(c)
                        } else {
                            None
                        }
                    });
                (t.dir.clone(), file)
            })
        }
        "torrent" => {
            let torrents = torrent::list().await;
            torrents
                .iter()
                .find(|t| t.get("id").and_then(|v| v.as_u64()) == Some(req.id))
                .map(|t| {
                    let folder = PathBuf::from(
                        t.get("output_folder").and_then(|v| v.as_str()).unwrap_or(""),
                    );
                    let name = t.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    let cand = folder.join(name);
                    let file = if cand.exists() { Some(cand) } else { None };
                    (folder, file)
                })
        }
        _ => None,
    };
    let Some((folder, file)) = target else {
        return Json(json!({ "ok": false, "error": "not found" }));
    };
    reveal(&folder, file.as_deref());
    Json(json!({ "ok": true }))
}

fn reveal(folder: &Path, file: Option<&Path>) {
    #[cfg(target_os = "macos")]
    {
        let mut cmd = std::process::Command::new("open");
        if let Some(f) = file {
            cmd.arg("-R").arg(f);
        } else {
            cmd.arg(folder);
        }
        let _ = cmd.spawn();
    }
    #[cfg(windows)]
    {
        let mut cmd = std::process::Command::new("explorer");
        if let Some(f) = file {
            cmd.arg(format!("/select,{}", f.display()));
        } else {
            cmd.arg(folder);
        }
        let _ = cmd.spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(folder).spawn();
    }
}

async fn api_dest_test(Json(dest): Json<state::Destination>) -> Json<Value> {
    match push::check(&dest.host, &dest.proxy).await {
        Ok(out) => Json(json!({ "ok": true, "result": out })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}


async fn api_search(
    State(app): State<Arc<App>>,
    Json(req): Json<Value>,
) -> Json<Value> {
    let query = req.get("query").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let category = req.get("category").and_then(|v| v.as_str()).unwrap_or("").to_string();
    if query.is_empty() {
        return Json(json!({ "ok": false, "error": "query is required", "results": [] }));
    }
    let results = search::search(&app.http, &query, &category, 40).await;
    Json(json!({ "ok": true, "results": results }))
}

async fn api_feeds(
    State(app): State<Arc<App>>,
    Json(mut data): Json<feeds::FeedsData>,
) -> Json<Value> {
    feeds::normalize(&mut data);
    let old = app.feeds.lock().unwrap().clone();
    if data.seen.is_empty() {
        data.seen = old.seen;
    }
    if data.recent.is_empty() {
        data.recent = old.recent;
    }
    if data.last_check == 0 {
        data.last_check = old.last_check;
    }
    if data.last_status.is_empty() {
        data.last_status = old.last_status;
    }
    *app.feeds.lock().unwrap() = data.clone();
    feeds::save(&app, &data);
    Json(json!({ "ok": true, "feeds": data }))
}

async fn api_feeds_check(State(app): State<Arc<App>>) -> Json<Value> {
    let status = feeds::poll_feeds(&app, true).await;
    Json(json!({ "ok": true, "status": status }))
}

#[derive(Deserialize)]
struct WatchesReq {
    watches: Vec<search::Watch>,
}

async fn api_watches(
    State(app): State<Arc<App>>,
    Json(req): Json<WatchesReq>,
) -> Json<Value> {
    let mut watches = req.watches;
    search::normalize_watches(&mut watches);
    *app.watches.lock().unwrap() = watches.clone();
    search::save_watches(&app, &watches);
    Json(json!({ "ok": true, "watches": watches }))
}

async fn api_watch_check(
    State(app): State<Arc<App>>,
    Json(req): Json<Value>,
) -> Json<Value> {
    let id = req.get("id").and_then(|v| v.as_str()).unwrap_or("");
    match search::check_watch_by_id(&app, id).await {
        Ok(status) => Json(json!({ "ok": true, "status": status })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}

async fn api_subtitles_search(
    State(app): State<Arc<App>>,
    Json(req): Json<Value>,
) -> Json<Value> {
    let query = req.get("query").and_then(|v| v.as_str()).unwrap_or("").trim();
    let language = req.get("language").and_then(|v| v.as_str()).unwrap_or("en");
    let season = req.get("season").and_then(|v| v.as_u64()).filter(|v| *v > 0).map(|v| v as u32);
    let episode = req.get("episode").and_then(|v| v.as_u64()).filter(|v| *v > 0).map(|v| v as u32);
    match subtitles::search(&app.http, query, language, season, episode).await {
        Ok(results) => Json(json!({ "ok": true, "results": results })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}"), "results": [] })),
    }
}

async fn api_subtitles_download(
    State(app): State<Arc<App>>,
    Json(req): Json<Value>,
) -> Json<Value> {
    let url = req.get("url").and_then(|v| v.as_str()).unwrap_or("");
    let name = req.get("name").and_then(|v| v.as_str()).unwrap_or("subtitle.srt");
    let dir = req
        .get("dir")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| app.settings.lock().unwrap().download_dir.clone());
    match subtitles::download(&app.http, url, &dir, name).await {
        Ok(path) => Json(json!({ "ok": true, "path": path })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}

async fn api_verify(State(app): State<Arc<App>>) -> Json<Value> {
    let issues = history::verify_files(&app);
    Json(json!({ "ok": true, "issues": issues }))
}

async fn api_backup(State(app): State<Arc<App>>) -> Json<Value> {
    let settings = app.settings.lock().unwrap().clone();
    let history_list = app.history.lock().unwrap().clone();
    let stats = app.stats.lock().unwrap().clone();
    let feeds_data = app.feeds.lock().unwrap().clone();
    let watches = app.watches.lock().unwrap().clone();
    Json(json!({
        "format": "harbor-backup",
        "version": 1,
        "app": "harbor",
        "app_version": env!("CARGO_PKG_VERSION"),
        "exported_at": state::now_secs(),
        "settings": settings,
        "history": history_list,
        "stats": stats,
        "feeds": feeds_data,
        "watches": watches,
    }))
}

async fn api_restore(State(app): State<Arc<App>>, Json(body): Json<Value>) -> Json<Value> {
    if body.get("format").and_then(|v| v.as_str()) != Some("harbor-backup") {
        return Json(json!({ "ok": false, "error": "not a Harbor backup file" }));
    }
    let Some(settings_val) = body.get("settings") else {
        return Json(json!({ "ok": false, "error": "backup has no settings" }));
    };
    let new_settings: Settings = match serde_json::from_value(settings_val.clone()) {
        Ok(s) => s,
        Err(e) => return Json(json!({ "ok": false, "error": format!("bad settings: {e}") })),
    };
    {
        let mut s = app.settings.lock().unwrap();
        *s = new_settings;
        std::fs::create_dir_all(&s.download_dir).ok();
    }
    app.save_settings();
    if let Some(v) = body.get("history") {
        if let Ok(list) = serde_json::from_value::<Vec<history::HistoryEntry>>(v.clone()) {
            history::save_history(&app, &list);
            *app.history.lock().unwrap() = list;
        }
    }
    if let Some(v) = body.get("stats") {
        if let Ok(st) = serde_json::from_value::<history::Stats>(v.clone()) {
            history::save_stats(&app, &st);
            *app.stats.lock().unwrap() = st;
        }
    }
    if let Some(v) = body.get("feeds") {
        if let Ok(mut f) = serde_json::from_value::<feeds::FeedsData>(v.clone()) {
            feeds::normalize(&mut f);
            feeds::save(&app, &f);
            *app.feeds.lock().unwrap() = f;
        }
    }
    if let Some(v) = body.get("watches") {
        if let Ok(mut w) = serde_json::from_value::<Vec<search::Watch>>(v.clone()) {
            search::normalize_watches(&mut w);
            search::save_watches(&app, &w);
            *app.watches.lock().unwrap() = w;
        }
    }
    torrent::apply_limits(&app).await;
    download::schedule(&app);
    Json(json!({ "ok": true }))
}

async fn api_torrent_detail(
    State(app): State<Arc<App>>,
    AxPath(id): AxPath<String>,
) -> Json<Value> {
    match torrent::detail(&app, &id).await {
        Ok(v) => Json(json!({ "ok": true, "result": v })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}

async fn api_torrent_stream(
    State(app): State<Arc<App>>,
    AxPath((id, idx)): AxPath<(String, u32)>,
    headers: HeaderMap,
) -> Response {
    let url = torrent::stream_url(&id, idx);
    let mut req = app.http.get(&url);
    if let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        req = req.header(header::RANGE, range);
    }
    match req.send().await {
        Ok(resp) => {
            let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(status);
            for h in [
                header::CONTENT_TYPE,
                header::CONTENT_LENGTH,
                header::CONTENT_RANGE,
                header::ACCEPT_RANGES,
                header::CONTENT_DISPOSITION,
            ] {
                if let Some(v) = resp.headers().get(&h) {
                    builder = builder.header(h, v.clone());
                }
            }
            let stream = resp.bytes_stream();
            builder
                .body(Body::from_stream(stream))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(e) => (StatusCode::BAD_GATEWAY, format!("stream failed: {e}")).into_response(),
    }
}

async fn ticker(app: Arc<App>) {
    let mut t = 0u64;
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let snapshot: Vec<Arc<state::Task>> = app.tasks.lock().unwrap().clone();
        for task in snapshot {
            let d = task.downloaded.load(Ordering::Relaxed);
            let prev = task.prev.swap(d, Ordering::Relaxed);
            task.speed.store(d.saturating_sub(prev), Ordering::Relaxed);
        }
        t += 1;
        // Pick up scheduled windows and delayed auto-retries.
        download::schedule(&app);
        if t % 5 == 0 {
            app.save_state();
        }
    }
}

fn open_browser(url: &str) {
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(url).status();
    }
    #[cfg(target_os = "windows")]
    {
        let _ = std::process::Command::new("cmd")
            .args(["/C", "start", "", url])
            .status();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(url).status();
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let app = App::load()?;
    let port = app.settings.lock().unwrap().port;

    tokio::spawn(ticker(app.clone()));
    {
        let feed_app = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                feeds::poll_due(&feed_app).await;
            }
        });
    }
    {
        let watch_app = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(45)).await;
                search::poll_watches(&watch_app).await;
            }
        });
    }
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        open_browser(&format!("http://127.0.0.1:{port}"));
    });

    println!("Harbor running at http://127.0.0.1:{port}");
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, router(app)).await?;
    Ok(())
}
