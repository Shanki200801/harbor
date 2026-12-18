use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde_json::Value;
use tokio::net::TcpStream;

use crate::state::App;

const RQBIT: &str = "http://127.0.0.1:3030";
const RQBIT_ADDR: &str = "127.0.0.1:3030";

async fn alive() -> bool {
    matches!(
        tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(RQBIT_ADDR)).await,
        Ok(Ok(_))
    )
}

/// Make sure the rqbit sidecar is running, starting it on demand.
pub async fn ensure(app: &Arc<App>) -> Result<()> {
    if alive().await {
        return Ok(());
    }
    let dir = app.settings.lock().unwrap().download_dir.clone();
    std::fs::create_dir_all(&dir).ok();
    let spawned = tokio::process::Command::new("rqbit")
        .args(["server", "start", &dir])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
    if spawned.is_err() {
        bail!("torrent engine (rqbit) is not installed - run: cargo install rqbit");
    }
    for _ in 0..50 {
        if alive().await {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    bail!("rqbit did not start")
}

pub async fn add_magnet(app: &Arc<App>, magnet: &str) -> Result<Value> {
    ensure(app).await?;
    let resp = app
        .http
        .post(format!("{RQBIT}/torrents"))
        .header("content-type", "text/plain")
        .body(magnet.to_string())
        .send()
        .await
        .context("rqbit add")?;
    if !resp.status().is_success() {
        bail!("rqbit: HTTP {} - {}", resp.status(), resp.text().await.unwrap_or_default());
    }
    Ok(resp.json().await.unwrap_or(Value::Null))
}

pub async fn add_file(app: &Arc<App>, bytes: Vec<u8>) -> Result<Value> {
    ensure(app).await?;
    let resp = app
        .http
        .post(format!("{RQBIT}/torrents"))
        .header("content-type", "application/octet-stream")
        .body(bytes)
        .send()
        .await
        .context("rqbit add")?;
    if !resp.status().is_success() {
        bail!("rqbit: HTTP {} - {}", resp.status(), resp.text().await.unwrap_or_default());
    }
    Ok(resp.json().await.unwrap_or(Value::Null))
}

pub async fn list() -> Vec<Value> {
    if !alive().await {
        return Vec::new();
    }
    let client = reqwest::Client::new();
    let mut torrents = match tokio::time::timeout(
        Duration::from_millis(700),
        client.get(format!("{RQBIT}/torrents")).send(),
    )
    .await
    {
        Ok(Ok(r)) if r.status().is_success() => match r.json::<Value>().await {
            Ok(v) => v
                .get("torrents")
                .and_then(|t| t.as_array())
                .cloned()
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        },
        _ => Vec::new(),
    };
    // The list endpoint is thin; enrich each torrent with its stats.
    for t in torrents.iter_mut() {
        let Some(id) = t.get("id").and_then(|v| v.as_u64()) else { continue };
        let stats: Value = match tokio::time::timeout(
            Duration::from_millis(500),
            client.get(format!("{RQBIT}/torrents/{id}/stats/v1")).send(),
        )
        .await
        {
            Ok(Ok(r)) if r.status().is_success() => r.json().await.unwrap_or(Value::Null),
            _ => Value::Null,
        };
        if let Some(obj) = t.as_object_mut() {
            if let Some(v) = stats.get("progress_bytes") { obj.insert("progress_bytes".into(), v.clone()); }
            if let Some(v) = stats.get("total_bytes") { obj.insert("total_bytes".into(), v.clone()); }
            if let Some(v) = stats.get("state") { obj.insert("state".into(), v.clone()); }
            if let Some(v) = stats.get("finished") { obj.insert("finished".into(), v.clone()); }
            if let Some(v) = stats.get("error") { obj.insert("error".into(), v.clone()); }
            if let Some(v) = stats.pointer("/live/download_speed/human_readable") {
                obj.insert("download_speed".into(), v.clone());
            }
        }
    }
    torrents
}

pub async fn action(app: &Arc<App>, id: &str, action: &str) -> Result<Value> {
    ensure(app).await?;
    let resp = app
        .http
        .post(format!("{RQBIT}/torrents/{id}/{action}"))
        .send()
        .await?;
    if !resp.status().is_success() {
        bail!("rqbit: HTTP {}", resp.status());
    }
    Ok(resp.json().await.unwrap_or(Value::Null))
}
