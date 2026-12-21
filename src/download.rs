use std::fs::{File, OpenOptions};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use futures_util::StreamExt;
use reqwest::header::{ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_RANGE, RANGE};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::state::{now_secs, App, Destination, Settings, Status, Task};
use chrono::Timelike;

/// Block size for segmented downloads. Also the resume granularity.
const BLOCK: u64 = 8 * 1024 * 1024;

/// True when new downloads may start now (schedule window is open).
pub fn schedule_allowed(settings: &Settings) -> bool {
    if !settings.schedule_enabled {
        return true;
    }
    let parse = |s: &str| -> Option<u32> {
        let mut it = s.trim().split(':');
        let h: u32 = it.next()?.parse().ok()?;
        let m: u32 = it.next()?.parse().ok()?;
        if h < 24 && m < 60 {
            Some(h * 60 + m)
        } else {
            None
        }
    };
    let start = parse(&settings.schedule_start).unwrap_or(0);
    let end = parse(&settings.schedule_end).unwrap_or(24 * 60 - 1);
    if start == end {
        return true;
    }
    let now = chrono::Local::now();
    let cur = now.hour() * 60 + now.minute();
    if start < end {
        cur >= start && cur < end
    } else {
        cur >= start || cur < end
    }
}

static RATE: LazyLock<Mutex<(Instant, u64)>> = LazyLock::new(|| Mutex::new((Instant::now(), 0)));

/// Global HTTP download throttle (bytes/s across all transfers).
async fn throttle(app: &App, n: u64) {
    let limit = app.settings.lock().unwrap().http_limit_bps.unwrap_or(0);
    if limit == 0 || n == 0 {
        return;
    }
    let now = Instant::now();
    let delay = {
        let mut st = RATE.lock().unwrap();
        if now.duration_since(st.0).as_secs_f64() >= 1.0 {
            st.0 = now;
            st.1 = 0;
        }
        st.1 = st.1.saturating_add(n);
        let need = st.1 as f64 / limit as f64;
        let elapsed = now.duration_since(st.0).as_secs_f64();
        (need - elapsed).max(0.0)
    };
    if delay > 0.0 {
        tokio::time::sleep(Duration::from_secs_f64(delay.min(2.0))).await;
    }
}

pub fn schedule(app: &Arc<App>) {
    let (max, allowed) = {
        let s = app.settings.lock().unwrap();
        (s.max_concurrent.max(1), schedule_allowed(&s))
    };
    if !allowed {
        return;
    }
    loop {
        if app.active.load(Ordering::SeqCst) >= max {
            break;
        }
        let now = now_secs();
        let snapshot: Vec<Arc<Task>> = app.tasks.lock().unwrap().clone();
        let next = snapshot.into_iter().find(|t| {
            *t.status.lock().unwrap() == Status::Queued
                && !t.running.load(Ordering::SeqCst)
                && !t.paused.load(Ordering::SeqCst)
                && t.retry_at.load(Ordering::Relaxed) <= now
        });
        let Some(task) = next else { break };
        task.running.store(true, Ordering::SeqCst);
        *task.status.lock().unwrap() = Status::Downloading;
        app.active.fetch_add(1, Ordering::SeqCst);
        let app2 = app.clone();
        tokio::spawn(async move {
            run(app2.clone(), task.clone()).await;
            task.running.store(false, Ordering::SeqCst);
            app2.active.fetch_sub(1, Ordering::SeqCst);
            schedule(&app2);
        });
    }
}

pub async fn run(app: Arc<App>, task: Arc<Task>) {
    let outcome = execute(&app, &task).await;
    match outcome {
        Ok(Some((note, local_path))) => {
            if let Some(path) = &local_path {
                *task.path.lock().unwrap() = Some(path.clone());
            }
            *task.status.lock().unwrap() = Status::Done;
            *task.note.lock().unwrap() = note;
            task.retries.store(0, Ordering::SeqCst);
            task.retry_at.store(0, Ordering::SeqCst);
            crate::history::record_complete(&app, &task, local_path.as_deref());
        }
        Ok(None) => {
            if task.cancelled.load(Ordering::SeqCst) {
                cleanup(&app, &task);
            } else {
                *task.status.lock().unwrap() = Status::Paused;
            }
        }
        Err(e) => {
            if task.cancelled.load(Ordering::SeqCst) {
                cleanup(&app, &task);
            } else if task.paused.load(Ordering::SeqCst) {
                *task.status.lock().unwrap() = Status::Paused;
            } else {
                let (auto, max_retries) = {
                    let s = app.settings.lock().unwrap();
                    (s.auto_retry, s.auto_retry_max.max(1))
                };
                let tries = task.retries.load(Ordering::Relaxed);
                if auto && tries < max_retries {
                    task.retries.store(tries + 1, Ordering::SeqCst);
                    let delay = 15u64 * (tries as u64 + 1);
                    task.retry_at.store(now_secs() + delay, Ordering::SeqCst);
                    *task.error.lock().unwrap() = None;
                    *task.note.lock().unwrap() = Some(format!(
                        "Auto-retry {}/{max_retries} in {delay}s after error: {e:#}",
                        tries + 1
                    ));
                    task.downloaded.store(0, Ordering::SeqCst);
                    task.prev.store(0, Ordering::SeqCst);
                    *task.status.lock().unwrap() = Status::Queued;
                } else {
                    *task.error.lock().unwrap() = Some(format!("{e:#}"));
                    *task.status.lock().unwrap() = Status::Error;
                }
            }
        }
    }
    task.speed.store(0, Ordering::SeqCst);
    app.save_state();
}

/// Download (and, with a destination, transfer) one task according to the
/// destination's mode:
/// - `direct`: download on the destination host itself (aria2/curl over SSH); no fallback.
/// - `stream`: segmented download here, blocks streamed to the destination in parts; no fallback.
/// - `push`: download here, then push the finished file (the original behavior).
/// - `auto` (default): direct, falling back to stream on error, then to push-after-download.
/// Returns Ok(None) when paused/cancelled mid-flight, Ok(Some((note, local_path))).
async fn execute(
    app: &Arc<App>,
    task: &Arc<Task>,
) -> Result<Option<(Option<String>, Option<PathBuf>)>> {
    let dest = task.dest.clone().and_then(|name| {
        app.settings
            .lock()
            .unwrap()
            .destinations
            .iter()
            .find(|d| d.name == name)
            .cloned()
    });
    let Some(dest) = dest else {
        return match run_inner(app, task).await? {
            Some(path) => Ok(Some((None, Some(path)))),
            None => Ok(None),
        };
    };
    let mode = if dest.mode.is_empty() {
        "auto"
    } else {
        dest.mode.as_str()
    };
    if mode == "push" {
        return local_then_push(app, task, &dest, Vec::new()).await;
    }

    let (total, ranges, discovered) = discover(app, task).await;
    let name = {
        let cur = task.name.lock().unwrap().clone();
        if !cur.is_empty() {
            cur
        } else if let Some(d) = discovered {
            d
        } else {
            format!("download-{}", task.id)
        }
    };
    let name = truncate_filename(&name);
    task.total.store(total, Ordering::SeqCst);
    let mut failures: Vec<String> = Vec::new();

    if mode == "auto" || mode == "direct" {
        match direct_download(app, task, &dest, &name, total).await {
            Ok(Some(note)) => {
                return Ok(Some((Some(prefix_failures(&failures, &note)), None)));
            }
            Ok(None) => return Ok(None),
            Err(e) => {
                if mode == "direct" {
                    return Err(e);
                }
                failures.push(format!("direct failed ({e:#})"));
            }
        }
    }

    if mode == "auto" || mode == "stream" {
        if ranges {
            match stream_download(app, task, &dest, &name, total).await {
                Ok(Some(note)) => {
                    return Ok(Some((Some(prefix_failures(&failures, &note)), None)));
                }
                Ok(None) => return Ok(None),
                Err(e) => {
                    if mode == "stream" {
                        return Err(e);
                    }
                    failures.push(format!("stream failed ({e:#})"));
                    let part = format!(
                        "{}/{}.part",
                        dest.path.trim_end_matches('/'),
                        name
                    );
                    let _ = crate::push::run(
                        &dest,
                        &format!("rm -f {}", shquote(&part)),
                    )
                    .await;
                }
            }
        } else if mode == "stream" {
            bail!("server does not support ranges (needed for streaming)");
        } else {
            failures.push("stream skipped (server does not support ranges)".to_string());
        }
    }

    local_then_push(app, task, &dest, failures).await
}

fn prefix_failures(failures: &[String], note: &str) -> String {
    if failures.is_empty() {
        note.to_string()
    } else {
        format!("{}; {}", failures.join("; "), note)
    }
}

async fn local_then_push(
    app: &Arc<App>,
    task: &Arc<Task>,
    dest: &Destination,
    failures: Vec<String>,
) -> Result<Option<(Option<String>, Option<PathBuf>)>> {
    match run_inner(app, task).await? {
        Some(path) => {
            task.transfer_done.store(0, Ordering::SeqCst);
            task.transfer_total.store(
                std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0),
                Ordering::SeqCst,
            );
            *task.status.lock().unwrap() = Status::Transferring;
            let note = match crate::push::push_progress(
                app,
                &path,
                &dest.name,
                Some(task.transfer_done.clone()),
            )
            .await
            {
                Ok(n) => n,
                Err(e) => format!("Push failed: {e:#}"),
            };
            Ok(Some((
                Some(prefix_failures(&failures, &note)),
                Some(path),
            )))
        }
        None => Ok(None),
    }
}

fn shquote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

const DIRECT_SH: &str = r#"#!/bin/bash
url="$1"; file="$2"; limit="$3"
mkdir -p "$(dirname "$file")" || exit 99
cd "$(dirname "$file")" || exit 99
if command -v aria2c >/dev/null 2>&1; then
  if [ -n "$limit" ]; then
    exec aria2c -x16 -s16 -k1M -c --console-log-level=notice --summary-interval=5 --max-download-limit="$limit" -o "$(basename "$file")" "$url"
  fi
  exec aria2c -x16 -s16 -k1M -c --console-log-level=notice --summary-interval=5 -o "$(basename "$file")" "$url"
else
  if [ -n "$limit" ]; then
    exec curl --fail -L -C - --retry 3 --limit-rate "$limit" -o "$(basename "$file")" "$url"
  fi
  exec curl --fail -L -C - --retry 3 -o "$(basename "$file")" "$url"
fi
"#;

/// Download on the destination host itself via SSH (aria2 if present, else curl).
/// Returns Ok(None) when paused/cancelled mid-flight.
async fn direct_download(
    app: &Arc<App>,
    task: &Arc<Task>,
    dest: &Destination,
    name: &str,
    total: u64,
) -> Result<Option<String>> {
    let dir = dest.path.trim_end_matches('/');
    let file = format!("{dir}/{name}");
    let script = format!("/tmp/harbor-direct-{}.sh", task.id);
    task.transfer_done.store(0, Ordering::SeqCst);
    task.transfer_total.store(0, Ordering::SeqCst);
    // Fresh attempt: never resume onto a stale error body from a previous try.
    if task.downloaded.load(Ordering::SeqCst) == 0 {
        let _ = crate::push::run(
            dest,
            &format!("rm -f {} {}.aria2", shquote(&file), shquote(&file)),
        )
        .await;
    }
    crate::push::write_remote(dest, &script, DIRECT_SH).await?;
    let limit = app
        .settings
        .lock()
        .unwrap()
        .http_limit_bps
        .filter(|v| *v > 0)
        .map(|v| v.to_string())
        .unwrap_or_default();
    let remote_cmd = format!(
        "bash {} {} {} {}",
        shquote(&script),
        shquote(&task.url),
        shquote(&file),
        shquote(&limit)
    );
    let mut child = crate::push::ssh(dest)
        .arg(&remote_cmd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .context("spawn ssh for direct download")?;

    use tokio::io::{AsyncBufReadExt, BufReader};
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    for stream in [
        child.stdout.take().map(|s| Box::new(s) as Box<dyn tokio::io::AsyncRead + Unpin + Send>),
        child.stderr.take().map(|s| Box::new(s) as Box<dyn tokio::io::AsyncRead + Unpin + Send>),
    ]
    .into_iter()
    .flatten()
    {
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut r = BufReader::new(stream);
            let mut line = String::new();
            loop {
                line.clear();
                match r.read_line(&mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let t = line.trim().trim_end_matches('\r').to_string();
                        if !t.is_empty() && tx.send(t).is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }
    drop(tx);

    let mut tail: std::collections::VecDeque<String> = Default::default();
    let mut status = None;
    loop {
        if task.paused.load(Ordering::SeqCst) || task.cancelled.load(Ordering::SeqCst) {
            let _ = child.kill().await;
            return Ok(None);
        }
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Some(line)) => {
                if total > 0 {
                    if let Some(pct) = parse_percent(&line) {
                        let done = (total as f64 * pct / 100.0) as u64;
                        task.downloaded.store(done.min(total), Ordering::SeqCst);
                    }
                }
                tail.push_back(line);
                if tail.len() > 5 {
                    tail.pop_front();
                }
            }
            Ok(None) => break,
            Err(_) => {
                if let Some(st) = child.try_wait()? {
                    status = Some(st);
                    break;
                }
            }
        }
    }
    let status = match status {
        Some(s) => s,
        None => child.wait().await?,
    };
    let _ = app;
    if status.success() {
        // Never trust exit code alone (e.g. an HTTP error body saved as the
        // file): the remote file must match the expected size exactly.
        if total > 0 {
            let remote_size: u64 = crate::push::run(
                dest,
                &format!("wc -c < {}", shquote(&file)),
            )
            .await?
            .trim()
            .parse()
            .unwrap_or(0);
            if remote_size != total {
                bail!(
                    "direct download size mismatch: got {remote_size} of {total} bytes"
                );
            }
            task.downloaded.store(total, Ordering::SeqCst);
        }
        Ok(Some(format!(
            "Downloaded directly on {}:{}/{}",
            dest.host, dir, name
        )))
    } else {
        bail!(
            "remote download exited with {}: {}",
            status,
            tail.into_iter().collect::<Vec<_>>().join(" | ")
        )
    }
}

fn parse_percent(line: &str) -> Option<f64> {
    let idx = line.rfind('%')?;
    let start = line[..idx]
        .char_indices()
        .rev()
        .skip_while(|(_, c)| c.is_ascii_digit() || *c == '.')
        .last()
        .map(|(i, _)| i)?;
    line[start..idx].trim().parse().ok()
}

const STREAM_RECV_PY: &str = r#"import sys, os, json
outdir, fname = sys.argv[1], sys.argv[2]
os.makedirs(outdir, exist_ok=True)
tmp = os.path.join(outdir, fname + ".part")
fd = os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
def readn(n):
    data = b""
    while len(data) < n:
        chunk = sys.stdin.buffer.read(n - len(data))
        if not chunk:
            raise EOFError("stream closed early")
        data += chunk
    return data
size = 0
while True:
    line = sys.stdin.buffer.readline()
    if not line:
        break
    m = json.loads(line)
    t = m.get("t")
    if t == "hello":
        size = m["size"]
        os.ftruncate(fd, size)
    elif t == "chunk":
        data = readn(m["len"])
        os.pwrite(fd, data, m["off"])
    elif t == "done":
        os.fsync(fd)
        os.close(fd)
        os.rename(tmp, os.path.join(outdir, fname))
        print("DONE", size, flush=True)
        break
"#;

enum StreamMsg {
    Hello { size: u64 },
    Chunk { off: u64, data: Vec<u8> },
    Done,
}

/// Segmented download here with blocks streamed to the destination in parts
/// over a single SSH pipe; the receiver `pwrite`s each block at its offset
/// and renames into place on completion. Returns Ok(None) when paused/cancelled.
async fn stream_download(
    app: &Arc<App>,
    task: &Arc<Task>,
    dest: &Destination,
    name: &str,
    total: u64,
) -> Result<Option<String>> {
    use tokio::io::AsyncWriteExt;
    if total == 0 {
        bail!("unknown total size (needed for streaming)");
    }
    task.transfer_done.store(0, Ordering::SeqCst);
    task.transfer_total.store(total, Ordering::SeqCst);
    let script = format!("/tmp/harbor-stream-recv-{}.py", task.id);
    crate::push::write_remote(dest, &script, STREAM_RECV_PY).await?;
    let remote_cmd = format!(
        "python3 -u {} {} {}",
        shquote(&script),
        shquote(&dest.path),
        shquote(name)
    );
    let mut child = crate::push::ssh(dest)
        .arg(&remote_cmd)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .context("spawn ssh receiver")?;
    let mut stdin = child.stdin.take().unwrap();

    let (tx, mut rx) = tokio::sync::mpsc::channel::<StreamMsg>(4);
    let tx_counter = task.transfer_done.clone();
    let writer = tokio::spawn(async move {
        let mut result: Result<()> = Ok(());
        while let Some(msg) = rx.recv().await {
            let written = match msg {
                StreamMsg::Hello { size } => stdin
                    .write_all(format!("{{\"t\":\"hello\",\"size\":{size}}}\n").as_bytes())
                    .await
                    .map_err(anyhow::Error::from),
                StreamMsg::Chunk { off, data } => {
                    let header = format!(
                        "{{\"t\":\"chunk\",\"off\":{off},\"len\":{}}}\n",
                        data.len()
                    );
                    match stdin.write_all(header.as_bytes()).await {
                        Ok(()) => match stdin.write_all(&data).await {
                            Ok(()) => {
                                tx_counter.fetch_add(
                                    data.len() as u64,
                                    Ordering::Relaxed,
                                );
                                Ok(())
                            }
                            Err(e) => Err(e.into()),
                        },
                        Err(e) => Err(e.into()),
                    }
                }
                StreamMsg::Done => {
                    let r = stdin
                        .write_all(b"{\"t\":\"done\"}\n")
                        .await
                        .map_err(anyhow::Error::from);
                    let _ = stdin.flush().await;
                    let _ = stdin.shutdown().await;
                    return r;
                }
            };
            if let Err(e) = written {
                result = Err(e);
                break;
            }
            let _ = stdin.flush().await;
        }
        let _ = stdin.shutdown().await;
        result
    });

    let nblocks = ((total + BLOCK - 1) / BLOCK) as usize;
    let cursor = Arc::new(AtomicUsize::new(0));
    let abort = Arc::new(AtomicBool::new(false));
    let conns = app
        .settings
        .lock()
        .unwrap()
        .connections
        .clamp(1, 16)
        .min(nblocks.max(1));
    tx.send(StreamMsg::Hello { size: total }).await.ok();

    let mut js: tokio::task::JoinSet<Result<()>> = tokio::task::JoinSet::new();
    for _ in 0..conns {
        js.spawn({
            let app = app.clone();
            let task = task.clone();
            let cursor = cursor.clone();
            let abort = abort.clone();
            let tx = tx.clone();
            async move {
                stream_worker(app, task, total, nblocks, cursor, abort, tx).await
            }
        });
    }
    let mut first_err = None;
    while let Some(res) = js.join_next().await {
        if let Ok(Err(e)) = res {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }

    if task.paused.load(Ordering::SeqCst) || task.cancelled.load(Ordering::SeqCst) {
        drop(tx);
        let _ = writer.await;
        let _ = child.wait_with_output().await;
        return Ok(None);
    }
    if let Some(e) = first_err {
        drop(tx);
        let _ = writer.await;
        let _ = child.wait_with_output().await;
        return Err(e);
    }
    if tx.send(StreamMsg::Done).await.is_err() {
        bail!("stream writer closed early");
    }
    drop(tx);
    writer.await.context("stream writer panicked")??;
    let out = child.wait_with_output().await.context("receiver exit")?;
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    if !out.status.success() || !stdout.contains("DONE") {
        bail!(
            "stream receiver failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let dir = dest.path.trim_end_matches('/');
    Ok(Some(format!(
        "Streamed in parts to {}:{}/{}",
        dest.host, dir, name
    )))
}

async fn stream_worker(
    app: Arc<App>,
    task: Arc<Task>,
    total: u64,
    nblocks: usize,
    cursor: Arc<AtomicUsize>,
    abort: Arc<AtomicBool>,
    tx: tokio::sync::mpsc::Sender<StreamMsg>,
) -> Result<()> {
    loop {
        if abort.load(Ordering::SeqCst)
            || task.paused.load(Ordering::SeqCst)
            || task.cancelled.load(Ordering::SeqCst)
        {
            abort.store(true, Ordering::SeqCst);
            return Ok(());
        }
        let idx = cursor.fetch_add(1, Ordering::SeqCst);
        if idx >= nblocks {
            return Ok(());
        }
        let start = idx as u64 * BLOCK;
        let end = (start + BLOCK).min(total) - 1;
        let mut last_err = None;
        for attempt in 0..4u32 {
            if abort.load(Ordering::SeqCst)
                || task.paused.load(Ordering::SeqCst)
                || task.cancelled.load(Ordering::SeqCst)
            {
                break;
            }
            match fetch_block_bytes(&app, &task, start, end).await {
                Ok(data) => {
                    task.downloaded
                        .fetch_add(data.len() as u64, Ordering::Relaxed);
                    if tx.send(StreamMsg::Chunk { off: start, data }).await.is_err() {
                        abort.store(true, Ordering::SeqCst);
                        return Ok(());
                    }
                    last_err = None;
                    break;
                }
                Err(e) => {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(500 * (attempt as u64 + 1))).await;
                }
            }
        }
        if task.paused.load(Ordering::SeqCst) || task.cancelled.load(Ordering::SeqCst) {
            abort.store(true, Ordering::SeqCst);
            return Ok(());
        }
        if let Some(e) = last_err {
            abort.store(true, Ordering::SeqCst);
            return Err(e);
        }
    }
}

async fn fetch_block_bytes(app: &App, task: &Task, start: u64, end: u64) -> Result<Vec<u8>> {
    let resp = app
        .http
        .get(&task.url)
        .header(RANGE, format!("bytes={start}-{end}"))
        .send()
        .await
        .context("range request")?;
    if resp.status() == StatusCode::OK && start > 0 {
        bail!("server ignored range request");
    }
    if !(resp.status().is_success() || resp.status() == StatusCode::PARTIAL_CONTENT) {
        bail!("HTTP {}", resp.status());
    }
    let mut buf: Vec<u8> = Vec::with_capacity((end - start + 1) as usize);
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        if task.paused.load(Ordering::SeqCst) || task.cancelled.load(Ordering::SeqCst) {
            bail!("interrupted");
        }
        buf.extend_from_slice(&chunk.context("read body")?);
    }
    if buf.len() as u64 != end - start + 1 {
        bail!("short block: {} of {}", buf.len(), end - start + 1);
    }
    throttle(app, buf.len() as u64).await;
    Ok(buf)
}

pub fn cleanup(app: &Arc<App>, task: &Arc<Task>) {
    if let Some(p) = task.part.lock().unwrap().clone() {
        let _ = std::fs::remove_file(&p);
        let _ = std::fs::remove_file(meta_path(&p));
    }
    app.tasks.lock().unwrap().retain(|t| t.id != task.id);
}

async fn run_inner(app: &Arc<App>, task: &Arc<Task>) -> Result<Option<PathBuf>> {
    let dir = task.dir.clone();
    std::fs::create_dir_all(&dir).ok();

    let (total, ranges, discovered) = discover(app, task).await;
    if let Some(discovered) = discovered {
        let mut name = task.name.lock().unwrap();
        if name.is_empty() {
            *name = discovered;
            drop(name);
            app.save_state();
        }
    }
    {
        let name = task.name.lock().unwrap();
        if name.is_empty() {
            drop(name);
            *task.name.lock().unwrap() = format!("download-{}", task.id);
        }
    }

    let name = task.name.lock().unwrap().clone();
    let final_path = unique_path(&dir, &name);
    // Include the task id so two downloads with the same filename never share
    // a .part file. The id is stable across restarts, so resume still works.
    let part = PathBuf::from(format!(
        "{}.{}.part",
        final_path.to_string_lossy(),
        task.id
    ));
    *task.part.lock().unwrap() = Some(part.clone());
    task.total.store(total, Ordering::SeqCst);

    let complete = if ranges && total > 0 {
        segmented(app, task, &part, total).await?
    } else {
        single(app, task, &part).await?
    };

    if !complete {
        return Ok(None);
    }
    if final_path.exists() {
        let alt = unique_path(&dir, &name);
        std::fs::rename(&part, &alt)?;
        let _ = std::fs::remove_file(meta_path(&part));
        return Ok(Some(alt));
    }
    std::fs::rename(&part, &final_path)?;
    let _ = std::fs::remove_file(meta_path(&part));
    Ok(Some(final_path))
}

async fn discover(app: &Arc<App>, task: &Arc<Task>) -> (u64, bool, Option<String>) {
    let mut total = 0u64;
    let mut ranges = false;
    let mut fname = None;

    if let Ok(r) = app.http.head(&task.url).send().await {
        if r.status().is_success() {
            total = r.content_length().unwrap_or(0);
            ranges = accept_ranges(&r);
            fname = filename_from_headers(&r);
        }
    }
    if total == 0 || !ranges {
        if let Ok(r) = app
            .http
            .get(&task.url)
            .header(RANGE, "bytes=0-0")
            .send()
            .await
        {
            if r.status() == StatusCode::PARTIAL_CONTENT {
                ranges = true;
                if let Some(cr) = r.headers().get(CONTENT_RANGE).and_then(|v| v.to_str().ok()) {
                    if let Some(t) = cr.rsplit('/').next() {
                        if let Ok(n) = t.trim().parse() {
                            total = n;
                        }
                    }
                }
                if fname.is_none() {
                    fname = filename_from_headers(&r);
                }
            } else if r.status().is_success() {
                total = r.content_length().unwrap_or(total);
                if fname.is_none() {
                    fname = filename_from_headers(&r);
                }
            }
        }
    }
    (total, ranges, fname)
}

fn accept_ranges(resp: &reqwest::Response) -> bool {
    resp.headers()
        .get(ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.to_ascii_lowercase().contains("bytes"))
        .unwrap_or(false)
}

fn filename_from_headers(resp: &reqwest::Response) -> Option<String> {
    let cd = resp.headers().get(CONTENT_DISPOSITION)?.to_str().ok()?;
    for part in cd.split(';') {
        let p = part.trim();
        if let Some(v) = p.strip_prefix("filename*=") {
            let v = v.trim_matches('"');
            if let Some(idx) = v.find("''") {
                return Some(sanitize(&v[idx + 2..]));
            }
            return Some(sanitize(v));
        }
        if let Some(v) = p.strip_prefix("filename=") {
            return Some(sanitize(v.trim_matches('"')));
        }
    }
    None
}

pub fn name_from_url(url: &str) -> Option<String> {
    let path = url.split(['?', '#']).next().unwrap_or(url);
    let seg = path.trim_end_matches('/').rsplit('/').next()?;
    if seg.is_empty() || seg.parse::<u16>().is_ok() {
        return None;
    }
    let name = sanitize(seg);
    if name.is_empty() {
        None
    } else {
        Some(name)
    }
}

fn sanitize(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    truncate_filename(cleaned.trim().trim_matches('.'))
}

/// Cap a filename component well under the 255-byte limit (macOS/Linux) so
/// long opaque URL tokens still make valid files. Keeps a short trailing
/// extension when there is one. Headroom is left for the `.part`/`.json`
/// resume suffixes and the " (n)" collision suffix.
fn truncate_filename(name: &str) -> String {
    const MAX: usize = 200;
    if name.len() <= MAX {
        return name.to_string();
    }
    let (stem, ext) = split_ext(name);
    let cut_at = |s: &str, limit: usize| {
        s.char_indices()
            .take_while(|(i, _)| *i < limit)
            .map(|(i, c)| i + c.len_utf8())
            .last()
            .unwrap_or(0)
    };
    if !ext.is_empty() && ext.len() <= 16 && !stem.is_empty() {
        let cut = cut_at(stem, MAX - ext.len());
        format!("{}{}", &stem[..cut], ext)
    } else {
        name[..cut_at(name, MAX)].to_string()
    }
}

fn unique_path(dir: &Path, name: &str) -> PathBuf {
    // Tasks persisted before sanitizing capped lengths can still carry an
    // over-long name; truncate here too so retries make valid paths.
    let truncated = truncate_filename(name);
    let name: &str = if truncated.is_empty() {
        "download"
    } else {
        &truncated
    };
    // Note: an existing ".part" file is intentionally NOT a collision - it is
    // resume data for this very download and must be reused.
    let p = dir.join(name);
    if !p.exists() {
        return p;
    }
    let (stem, ext) = split_ext(name);
    for i in 1..1000 {
        let cand = dir.join(format!("{stem} ({i}){ext}"));
        if !cand.exists() {
            return cand;
        }
    }
    dir.join(format!("{stem}-{}", now_secs()))
}

fn split_ext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(i) if i > 0 => (&name[..i], &name[i..]),
        _ => (name, ""),
    }
}

// ---------------------------------------------------------------------------
// Segmented (parallel) download with per-block resume bitmap
// ---------------------------------------------------------------------------

async fn segmented(app: &Arc<App>, task: &Arc<Task>, part: &Path, total: u64) -> Result<bool> {
    let nblocks = ((total + BLOCK - 1) / BLOCK) as usize;
    let (mut bitmap, already) = load_meta(part, total).unwrap_or_else(|| (vec![0u8; nblocks], 0));
    for b in bitmap.iter_mut() {
        if *b == 2 {
            *b = 0; // in-flight blocks from a previous run are incomplete
        }
    }
    task.downloaded.store(already, Ordering::SeqCst);

    if bitmap.iter().all(|&b| b == 1) {
        return Ok(true);
    }

    let file = Arc::new(
        OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(part)?,
    );
    if file.metadata()?.len() != total {
        file.set_len(total)?;
    }

    let bitmap = Arc::new(Mutex::new(bitmap));
    let cursor = Arc::new(AtomicUsize::new(0));
    let abort = Arc::new(AtomicBool::new(false));
    let conns = app
        .settings
        .lock()
        .unwrap()
        .connections
        .clamp(1, 16)
        .min(nblocks.max(1));

    let mut js: JoinSet<Result<()>> = JoinSet::new();
    for _ in 0..conns {
        js.spawn(worker(
            app.clone(),
            task.clone(),
            file.clone(),
            bitmap.clone(),
            cursor.clone(),
            abort.clone(),
            total,
            part.to_path_buf(),
        ));
    }
    let mut first_err = None;
    while let Some(res) = js.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(anyhow!("worker panicked: {e}"));
                }
            }
        }
    }
    save_meta(part, total, &bitmap.lock().unwrap());
    if let Some(e) = first_err {
        return Err(e);
    }
    let all_done = bitmap.lock().unwrap().iter().all(|&b| b == 1);
    Ok(all_done)
}

#[allow(clippy::too_many_arguments)]
async fn worker(
    app: Arc<App>,
    task: Arc<Task>,
    file: Arc<File>,
    bitmap: Arc<Mutex<Vec<u8>>>,
    cursor: Arc<AtomicUsize>,
    abort: Arc<AtomicBool>,
    total: u64,
    part: PathBuf,
) -> Result<()> {
    loop {
        if task.paused.load(Ordering::SeqCst)
            || task.cancelled.load(Ordering::SeqCst)
            || abort.load(Ordering::SeqCst)
        {
            return Ok(());
        }
        let idx = {
            let mut bm = bitmap.lock().unwrap();
            take_next(&mut bm, &cursor)
        };
        let Some(idx) = idx else { return Ok(()) };
        let start = idx as u64 * BLOCK;
        let end = (start + BLOCK).min(total) - 1;

        let mut last_err = None;
        for attempt in 0..4u32 {
            if task.paused.load(Ordering::SeqCst)
                || task.cancelled.load(Ordering::SeqCst)
                || abort.load(Ordering::SeqCst)
            {
                break;
            }
            match fetch_block(&app, &task, &file, start, end).await {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(e) => {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(500 * (attempt as u64 + 1))).await;
                }
            }
        }

        if task.paused.load(Ordering::SeqCst)
            || task.cancelled.load(Ordering::SeqCst)
            || abort.load(Ordering::SeqCst)
        {
            bitmap.lock().unwrap()[idx] = 0;
            return Ok(());
        }

        match last_err {
            None => {
                let bm = {
                    let mut bm = bitmap.lock().unwrap();
                    bm[idx] = 1;
                    bm.clone()
                };
                save_meta(&part, total, &bm);
            }
            Some(e) => {
                bitmap.lock().unwrap()[idx] = 0;
                abort.store(true, Ordering::SeqCst);
                return Err(e);
            }
        }
    }
}

fn take_next(bm: &mut [u8], cursor: &AtomicUsize) -> Option<usize> {
    let n = bm.len();
    if n == 0 {
        return None;
    }
    let start = cursor.load(Ordering::Relaxed) % n;
    for i in 0..n {
        let idx = (start + i) % n;
        if bm[idx] == 0 {
            bm[idx] = 2;
            cursor.store(idx + 1, Ordering::Relaxed);
            return Some(idx);
        }
    }
    None
}

/// Positional write that works on Unix and Windows.
fn write_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        file.write_all_at(buf, offset)
    }
    #[cfg(windows)]
    {
        let mut pos = offset;
        let mut rest = buf;
        while !rest.is_empty() {
            let n = file.seek_write(rest, pos)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                ));
            }
            pos += n as u64;
            rest = &rest[n..];
        }
        Ok(())
    }
}

async fn fetch_block(app: &App, task: &Task, file: &File, start: u64, end: u64) -> Result<()> {
    let resp = app
        .http
        .get(&task.url)
        .header(RANGE, format!("bytes={start}-{end}"))
        .send()
        .await
        .context("range request")?;
    if resp.status() == StatusCode::OK && start > 0 {
        bail!("server ignored range request");
    }
    if !(resp.status().is_success() || resp.status() == StatusCode::PARTIAL_CONTENT) {
        bail!("HTTP {}", resp.status());
    }

    let mut pos = start;
    let mut written = 0u64;
    let mut stream = resp.bytes_stream();

    let result: Result<()> = async {
        while let Some(chunk) = stream.next().await {
            if task.paused.load(Ordering::SeqCst) || task.cancelled.load(Ordering::SeqCst) {
                bail!("interrupted");
            }
            let chunk = chunk.context("read body")?;
            write_at(file, &chunk, pos)?;
            pos += chunk.len() as u64;
            written += chunk.len() as u64;
            task.downloaded.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            throttle(app, chunk.len() as u64).await;
        }
        if pos != end + 1 {
            bail!("short block: {} of {}", pos - start, end - start + 1);
        }
        Ok(())
    }
    .await;

    if result.is_err() {
        task.downloaded.fetch_sub(written, Ordering::Relaxed);
    }
    result
}

#[derive(Serialize, Deserialize)]
struct PartMeta {
    total: u64,
    done: Vec<[usize; 2]>,
}

fn meta_path(part: &Path) -> PathBuf {
    PathBuf::from(format!("{}.json", part.to_string_lossy()))
}

fn load_meta(part: &Path, total: u64) -> Option<(Vec<u8>, u64)> {
    let data = std::fs::read(meta_path(part)).ok()?;
    let m: PartMeta = serde_json::from_slice(&data).ok()?;
    if m.total != total {
        return None;
    }
    let n = ((total + BLOCK - 1) / BLOCK) as usize;
    let mut bm = vec![0u8; n];
    for [s, e] in m.done {
        let hi = e.min(n.saturating_sub(1));
        for i in s..=hi {
            if i < n {
                bm[i] = 1;
            }
        }
    }
    let mut done = 0u64;
    for i in 0..n {
        if bm[i] == 1 {
            done += ((i as u64 + 1) * BLOCK).min(total) - i as u64 * BLOCK;
        }
    }
    Some((bm, done))
}

fn save_meta(part: &Path, total: u64, bm: &[u8]) {
    let mut done = Vec::new();
    let mut i = 0;
    while i < bm.len() {
        if bm[i] == 1 {
            let s = i;
            while i + 1 < bm.len() && bm[i + 1] == 1 {
                i += 1;
            }
            done.push([s, i]);
        }
        i += 1;
    }
    let m = PartMeta { total, done };
    if let Ok(data) = serde_json::to_vec(&m) {
        let path = meta_path(part);
        let tmp = PathBuf::from(format!("{}.tmp", path.to_string_lossy()));
        if std::fs::write(&tmp, data).is_ok() {
            let _ = std::fs::rename(&tmp, &path);
        }
    }
}

// ---------------------------------------------------------------------------
// Single-stream fallback (servers without range support)
// ---------------------------------------------------------------------------

async fn single(app: &Arc<App>, task: &Arc<Task>, part: &Path) -> Result<bool> {
    let resp = app.http.get(&task.url).send().await.context("request")?;
    if !resp.status().is_success() {
        bail!("HTTP {}", resp.status());
    }
    task.downloaded.store(0, Ordering::SeqCst);
    task.total
        .store(resp.content_length().unwrap_or(0), Ordering::SeqCst);

    use std::io::Write;
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(part)?;
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        if task.paused.load(Ordering::SeqCst) || task.cancelled.load(Ordering::SeqCst) {
            return Ok(false);
        }
        let chunk = chunk.context("read body")?;
        f.write_all(&chunk)?;
        task.downloaded.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        throttle(app, chunk.len() as u64).await;
    }
    Ok(true)
}
