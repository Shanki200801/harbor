use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Context, Result};

use crate::state::App;

/// Push a finished download to a configured destination (NAS, laptop, server…).
pub async fn push(app: &Arc<App>, file: &Path, dest_name: &str) -> Result<String> {
    push_inner(app, file, dest_name, None).await
}

/// Push a finished download to a destination, into a specific remote directory
/// (used for multi-file torrents, which land in `<remote_dir>/`).
pub async fn push_to(app: &Arc<App>, file: &Path, dest_name: &str, remote_dir: &str) -> Result<String> {
    push_inner(app, file, dest_name, Some(remote_dir)).await
}

async fn push_inner(
    app: &Arc<App>,
    file: &Path,
    dest_name: &str,
    remote_dir: Option<&str>,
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
    copy(file, &dest.host, dir, &dest.proxy).await?;
    if !keep {
        let _ = std::fs::remove_file(file);
    }
    let name = file.file_name().unwrap_or_default().to_string_lossy();
    Ok(format!("Pushed to {}:{}/{}", dest.host, dir, name))
}

/// Copy a file to host:dir over SSH, creating the directory if needed.
/// Uses `ssh host "cat > file"` instead of scp so it works on minimal hosts
/// (like OpenWrt routers) that have no SFTP subsystem.
pub async fn copy(file: &Path, host: &str, dir: &str, proxy: &str) -> Result<()> {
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
        use tokio::io::AsyncWriteExt;
        let mut stdin = child.stdin.take().unwrap();
        tokio::io::copy(&mut src, &mut stdin).await.context("transfer")?;
        stdin.shutdown().await.ok();
    }
    let st = child.wait().await?;
    if !st.success() {
        bail!("copy to {host}:{dir} failed");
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
