use std::fs::{File, OpenOptions};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use futures_util::StreamExt;
use reqwest::header::{ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_RANGE, RANGE};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::state::{now_secs, App, Status, Task};

/// Block size for segmented downloads. Also the resume granularity.
const BLOCK: u64 = 8 * 1024 * 1024;

pub fn schedule(app: &Arc<App>) {
    let max = app.settings.lock().unwrap().max_concurrent.max(1);
    loop {
        if app.active.load(Ordering::SeqCst) >= max {
            break;
        }
        let snapshot: Vec<Arc<Task>> = app.tasks.lock().unwrap().clone();
        let next = snapshot.into_iter().find(|t| {
            *t.status.lock().unwrap() == Status::Queued
                && !t.running.load(Ordering::SeqCst)
                && !t.paused.load(Ordering::SeqCst)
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
    let outcome = run_inner(&app, &task).await;
    match outcome {
        Ok(Some(path)) => {
            *task.path.lock().unwrap() = Some(path.clone());
            *task.status.lock().unwrap() = Status::Done;
            if let Some(dest) = task.dest.clone() {
                match crate::push::push(&app, &path, &dest).await {
                    Ok(note) => *task.note.lock().unwrap() = Some(note),
                    Err(e) => *task.note.lock().unwrap() = Some(format!("Push failed: {e:#}")),
                }
            }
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
                *task.error.lock().unwrap() = Some(format!("{e:#}"));
                *task.status.lock().unwrap() = Status::Error;
            }
        }
    }
    task.speed.store(0, Ordering::SeqCst);
    app.save_state();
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
    }
    Ok(true)
}
