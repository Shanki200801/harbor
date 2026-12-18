mod download;
mod push;
mod state;
mod torrent;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use axum::extract::{Path as AxPath, State};
use axum::response::Html;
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
    let torrents = torrent::list().await;
    Json(json!({
        "tasks": tasks,
        "settings": settings,
        "globalSpeed": global,
        "active": active,
        "torrents": torrents,
    }))
}

#[derive(Deserialize)]
struct AddReq {
    urls: Vec<String>,
    dir: Option<String>,
    dest: Option<String>,
}

async fn api_add(State(app): State<Arc<App>>, Json(req): Json<AddReq>) -> Json<Value> {
    let mut added = Vec::new();
    let mut errors = Vec::new();
    for raw in req.urls {
        let url = raw.trim().to_string();
        if url.is_empty() {
            continue;
        }
        if url.starts_with("magnet:") {
            match torrent::add_magnet(&app, &url).await {
                Ok(_) => added.push("torrent".to_string()),
                Err(e) => errors.push(format!("{e:#}")),
            }
        } else {
            let id = app.add_task(&url, req.dir.clone(), req.dest.clone());
            added.push(id.to_string());
        }
    }
    download::schedule(&app);
    app.save_state();
    Json(json!({ "added": added, "errors": errors }))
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
            if matches!(status, Status::Paused | Status::Error) {
                *task.error.lock().unwrap() = None;
                *task.status.lock().unwrap() = Status::Queued;
            }
        }
        "retry" => {
            task.paused.store(false, Ordering::SeqCst);
            task.cancelled.store(false, Ordering::SeqCst);
            if matches!(status, Status::Error) {
                *task.error.lock().unwrap() = None;
                task.downloaded.store(0, Ordering::SeqCst);
                task.prev.store(0, Ordering::SeqCst);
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

async fn api_torrent(State(app): State<Arc<App>>, Json(req): Json<TorrentReq>) -> Json<Value> {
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
        Ok(v) => Json(json!({ "ok": true, "result": v })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}

async fn api_torrent_action(
    State(app): State<Arc<App>>,
    AxPath((id, action)): AxPath<(String, String)>,
) -> Json<Value> {
    let rq_action = match action.as_str() {
        "resume" => "start",
        other => other,
    };
    match torrent::action(&app, &id, rq_action).await {
        Ok(v) => Json(json!({ "ok": true, "result": v })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
    }
}

async fn api_dest_test(Json(dest): Json<state::Destination>) -> Json<Value> {
    match push::check(&dest.host, &dest.proxy).await {
        Ok(out) => Json(json!({ "ok": true, "result": out })),
        Err(e) => Json(json!({ "ok": false, "error": format!("{e:#}") })),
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
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        open_browser(&format!("http://127.0.0.1:{port}"));
    });

    println!("Harbor running at http://127.0.0.1:{port}");
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, router(app)).await?;
    Ok(())
}
