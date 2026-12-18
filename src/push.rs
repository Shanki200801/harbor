use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Context, Result};

use crate::state::{App, Destination};

/// Push a finished download to a configured destination (NAS, laptop, server…),
/// counting transferred bytes into `progress` as they are sent.
pub async fn push_progress(
    app: &Arc<App>,
    file: &Path,
    dest_name: &str,
    progress: Option<Arc<std::sync::atomic::AtomicU64>>,
) -> Result<String> {
    push_inner(app, file, dest_name, None, progress).await
}

/// Push a finished download to a destination, into a specific remote directory
/// (used for multi-file torrents, which land in `<remote_dir>/`).
pub async fn push_to(
    app: &Arc<App>,
    file: &Path,
    dest_name: &str,
    remote_dir: &str,
    progress: Option<Arc<std::sync::atomic::AtomicU64>>,
) -> Result<String> {
    push_inner(app, file, dest_name, Some(remote_dir), progress).await
}

async fn push_inner(
    app: &Arc<App>,
    file: &Path,
    dest_name: &str,
    remote_dir: Option<&str>,
    progress: Option<Arc<std::sync::atomic::AtomicU64>>,
) -> Result<String> {
    let (dest, keep) = {
        let s = app.settings.lock().unwrap();
        (
            s.destinations
                .iter()
                .find(|d| d.name == dest_name)
                .cloned(),
            s.keep_local,
        )
    };
    let Some(dest) = dest else {
        bail!("destination '{dest_name}' not found");
    };
    let dir = remote_dir.unwrap_or(&dest.path);
    copy(file, &dest.host, dir, &dest.proxy, progress).await?;
    if !keep {
        let _ = std::fs::remove_file(file);
    }
    let name = file.file_name().unwrap_or_default().to_string_lossy();
    Ok(format!("Pushed to {}:{}/{}", dest.host, dir, name))
}

/// Base ssh command for a destination (host as the final argument).
pub fn ssh(dest: &Destination) -> tokio::process::Command {
    let mut ssh = tokio::process::Command::new("ssh");
    ssh.args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]);
    if !dest.proxy.is_empty() {
        ssh.args(["-o", &format!("ProxyCommand={}", dest.proxy)]);
    }
    ssh.arg(&dest.host);
    ssh
}

/// Run a command on the destination host; returns stdout on success.
pub async fn run(dest: &Destination, remote_cmd: &str) -> Result<String> {
    let out = ssh(dest)
        .arg(remote_cmd)
        .output()
        .await
        .context("spawn ssh")?;
    if !out.status.success() {
        bail!(
            "ssh to {} failed: {}",
            dest.host,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Write a text file on the destination host (used for helper scripts).
pub async fn write_remote(dest: &Destination, remote_path: &str, contents: &str) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut child = ssh(dest)
        .arg(format!("cat > '{}'", remote_path.replace('\'', "'\\''")))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .context("spawn ssh")?;
    {
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(contents.as_bytes()).await?;
        stdin.shutdown().await.ok();
    }
    let st = child.wait().await?;
    if !st.success() {
        bail!("writing {} on {} failed", remote_path, dest.host);
    }
    Ok(())
}

/// Copy a file to host:dir over SSH, creating the directory if needed.
/// Uses `ssh host "cat > file"` instead of scp so it works on minimal hosts
/// (like OpenWrt routers) that have no SFTP subsystem.
pub async fn copy(
    file: &Path,
    host: &str,
    dir: &str,
    proxy: &str,
    progress: Option<Arc<std::sync::atomic::AtomicU64>>,
) -> Result<()> {
    if host.is_empty() {
        bail!("host not configured");
    }
    let name = file
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_string();
    let remote = format!("{dir}/{name}");

    let mut ssh = tokio::process::Command::new("ssh");
    ssh.args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]);
    if !proxy.is_empty() {
        ssh.args(["-o", &format!("ProxyCommand={proxy}")]);
    }
    ssh.args([host, &format!("mkdir -p '{}'", dir)]);
    let st = ssh.status().await.context("spawn ssh")?;
    if !st.success() {
        bail!("ssh to {host} failed");
    }

    let mut ssh = tokio::process::Command::new("ssh");
    ssh.args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]);
    if !proxy.is_empty() {
        ssh.args(["-o", &format!("ProxyCommand={proxy}")]);
    }
    ssh.arg(host)
        .arg(format!("cat > '{}'", remote))
        .stdin(std::process::Stdio::piped());
    let mut child = ssh.spawn().context("spawn ssh")?;
    let mut src = tokio::fs::File::open(file).await?;
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stdin = child.stdin.take().unwrap();
        let mut buf = vec![0u8; 256 * 1024];
        loop {
            let n = src.read(&mut buf).await.context("read source")?;
            if n == 0 {
                break;
            }
            stdin
                .write_all(&buf[..n])
                .await
                .context("transfer")?;
            if let Some(p) = &progress {
                p.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
            }
        }
        stdin.shutdown().await.ok();
    }
    let st = child.wait().await?;
    if !st.success() {
        bail!("copy to {host}:{dir} failed");
    }
    // Verify the remote file size before declaring the copy successful.
    let local_len = std::fs::metadata(file).map(|m| m.len()).unwrap_or(0);
    if local_len > 0 {
        let dest = Destination {
            name: String::new(),
            host: host.to_string(),
            path: dir.to_string(),
            proxy: proxy.to_string(),
            mode: String::new(),
        };
        let remote = format!("{dir}/{name}");
        let remote_size: u64 = run(
            &dest,
            &format!("wc -c < '{}'", remote.replace('\'', "'\\''")),
        )
        .await?
        .trim()
        .parse()
        .unwrap_or(0);
        if remote_size != local_len {
            bail!("copy size mismatch: got {remote_size} of {local_len} bytes on {host}");
        }
    }
    Ok(())
}

/// Quick connectivity check used by the settings UI.
pub async fn check(host: &str, proxy: &str) -> Result<String> {
    if host.is_empty() {
        bail!("host not configured");
    }
    let mut ssh = tokio::process::Command::new("ssh");
    ssh.args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]);
    if !proxy.is_empty() {
        ssh.args(["-o", &format!("ProxyCommand={proxy}")]);
    }
    ssh.args([host, "echo ok && uname -s"]);
    let out = ssh.output().await.context("spawn ssh")?;
    if !out.status.success() {
        bail!("ssh to {host} failed: {}", String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}
