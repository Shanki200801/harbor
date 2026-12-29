# Harbor

[![release](https://img.shields.io/github/v/release/Shanki200801/harbor?color=3cc8f0)](https://github.com/Shanki200801/harbor/releases)
[![CI](https://github.com/Shanki200801/harbor/actions/workflows/release.yml/badge.svg)](https://github.com/Shanki200801/harbor/actions/workflows/release.yml)
[![license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

A small, fast download manager in Rust with a built-in web UI. Think XDM, but
tiny, and able to drop finished files straight onto your NAS or any other
SSH-reachable machine on your tailnet.

No Electron. One binary + one HTML page.

![Harbor UI](docs/ui.png)

<table>
  <tr>
    <td width="50%"><b>Torrent search</b><br><img src="docs/search.png" alt="Torrent search"></td>
    <td width="50%"><b>RSS / Atom feeds</b><br><img src="docs/feeds.png" alt="RSS / Atom feeds"></td>
  </tr>
  <tr>
    <td width="50%"><b>Watched searches</b><br><img src="docs/watches.png" alt="Watched searches"></td>
    <td width="50%"><b>Subtitles</b><br><img src="docs/subtitles.png" alt="Subtitles"></td>
  </tr>
  <tr>
    <td colspan="2"><b>Stats, history &amp; backups</b><br><img src="docs/stats.png" alt="Stats, history and backups"></td>
  </tr>
</table>

## Features

- **Parallel downloads** - files are split into 8 MiB blocks fetched over up to
  16 concurrent connections (XDM-style), server permitting (`Range` support).
- **Resumable** - the completed-block bitmap is persisted next to the partial
  file, so a pause, crash or restart continues exactly where it left off.
  Unfinished downloads auto-resume when Harbor starts.
- **Queue** - configurable max concurrent downloads; the rest wait.
- **Push to devices** - after a download completes, copy it to a configured
  destination over SSH: your NAS, a laptop, a server. Works over Tailscale
  (including userspace-networking setups via a SOCKS proxy).
- **Torrents** - magnets and `.torrent` files are handed to
  [rqbit](https://github.com/ikatson/rqbit), a tiny Rust BitTorrent engine that
  Harbor starts on demand.
- **Web UI** - tabs for downloads, search, feeds, watched searches, subtitles
  and stats; dark/light theme and accent color; drag & drop `.torrent`, pause /
  resume / cancel / retry.
- **Auto-sort** - optionally file finished downloads into Videos, Music,
  Documents, Archives, Apps, Images and Other folders (names configurable).
- **Torrent search & watches** - search Knaben, The Pirate Bay, Torrents-CSV and
  YTS from the UI; save a search as a watch and let Harbor add new matches on a
  schedule (first check baselines current results, later checks add unseen ones).
- **RSS / Atom feeds** - poll any feed and auto-download matching releases with
  include/exclude words or `/regex/` rules; `new_only` mode collapses releases
  of the same episode so one episode is grabbed once.
- **Share-link resolver** - paste Google Drive (files, Docs, Sheets, Slides),
  MediaFire, OneDrive/SharePoint or Dropbox share pages and Harbor resolves the
  direct download URL before queueing.
- **Subtitles** - search OpenSubtitles (anonymous) and Gestdown (TV episodes)
  and save `.srt` files straight into a chosen folder.
- **Stream while downloading** - play torrent video/audio files in the browser
  through rqbit's range-capable stream endpoint before the torrent completes.
- **Transfer controls** - scheduled start window (`HH:MM`), global HTTP speed
  limit (also passed to remote aria2c/curl), automatic retry with backoff,
  duplicate detection against queue and history, finished-file health check
  with one-click re-download.
- **History, stats & backup** - completed downloads with daily/category stats
  persisted locally; export/restore settings, feeds, watches, history and stats
  as JSON; saved local folders for quick access in the add bar.

## Install

Prebuilt binaries for macOS (arm64 / x64), Linux (x64) and Windows (x64) are
attached to every release on GitHub.

### macOS

The release binary is ad-hoc signed, not notarized, so Gatekeeper may block a
copy downloaded through a browser ("cannot be opened because the developer
cannot be verified" / "harbor is damaged"). Pick the asset for your CPU
(`harbor-aarch64-apple-darwin` on Apple Silicon, `harbor-x86_64-apple-darwin`
on Intel) and install it with `curl` (or `gh release download`), which avoids
the browser quarantine flag:

```sh
mkdir -p ~/.local/bin
case "$(uname -m)" in
  arm64|aarch64) asset=harbor-aarch64-apple-darwin ;;
  *)             asset=harbor-x86_64-apple-darwin ;;
esac
curl -fL -o ~/.local/bin/harbor \
  "https://github.com/Shanki200801/harbor/releases/latest/download/$asset"
chmod +x ~/.local/bin/harbor
~/.local/bin/harbor          # opens http://127.0.0.1:8484
```

If you downloaded the binary through a browser instead, move it into place and
remove the quarantine attribute:

```sh
mkdir -p ~/.local/bin
mv ~/Downloads/harbor-aarch64-apple-darwin ~/.local/bin/harbor   # or x86_64 on Intel
chmod +x ~/.local/bin/harbor
xattr -d com.apple.quarantine ~/.local/bin/harbor 2>/dev/null || true
```

If macOS still refuses to launch it, sign the binary locally and clear the
quarantine flag recursively, or click **Open Anyway** under **System Settings →
Privacy & Security**:

```sh
codesign --force --sign - ~/.local/bin/harbor
xattr -dr com.apple.quarantine ~/.local/bin/harbor 2>/dev/null || true
```

Make sure `~/.local/bin` is on your `PATH`, then run `harbor`. Torrents need
the rqbit engine available as `rqbit` on your `PATH`:

```sh
brew install rqbit           # or: cargo install rqbit --locked
```

### Linux

The prebuilt binary is x86_64 and needs glibc 2.39 or newer (Ubuntu 24.04+,
Linux Mint 22+, Debian 13+, Fedora 40+). On an older distro or on ARM,
[build from source](#build-from-source) instead.

```sh
mkdir -p ~/.local/bin
curl -fL -o ~/.local/bin/harbor \
  https://github.com/Shanki200801/harbor/releases/latest/download/harbor-x86_64-unknown-linux-gnu
chmod +x ~/.local/bin/harbor
~/.local/bin/harbor          # opens http://127.0.0.1:8484
```

If `harbor` is not found by name, add `~/.local/bin` to your `PATH` in
`~/.bashrc` or `~/.zshrc`, then open a new terminal:

```sh
export PATH="$HOME/.local/bin:$PATH"
```

For torrents, also install the rqbit engine (on ARM, use `rqbit-linux-arm64`):

```sh
curl -fL -o ~/.local/bin/rqbit \
  https://github.com/ikatson/rqbit/releases/latest/download/rqbit-linux-amd64
chmod +x ~/.local/bin/rqbit
```

### Windows

Run this in PowerShell (x64, no admin needed). It downloads Harbor and adds its
folder to your user `PATH`:

```powershell
$dir = "$env:LOCALAPPDATA\Programs\Harbor"
New-Item -ItemType Directory -Force $dir | Out-Null
curl.exe -fL -o "$dir\harbor.exe" https://github.com/Shanki200801/harbor/releases/latest/download/harbor-x86_64-pc-windows-msvc.exe

$path = [Environment]::GetEnvironmentVariable("Path", "User")
if (($path -split ";") -notcontains $dir) {
  [Environment]::SetEnvironmentVariable("Path", "$path;$dir", "User")
}
```

Open a new terminal and run `harbor`. The binary is unsigned, so if you
download it through a browser SmartScreen may warn: choose **More info → Run
anyway**.

For torrents, put the rqbit engine in the same folder:

```powershell
curl.exe -fL -o "$env:LOCALAPPDATA\Programs\Harbor\rqbit.exe" https://github.com/ikatson/rqbit/releases/latest/download/rqbit.exe
```

Pushing to remote devices uses the OpenSSH client built into Windows.

### Quick launch alias

`harbor` runs in the foreground and holds the terminal. These shortcuts give you
`hb`, which starts Harbor in the background (or just opens the UI if it is
already running), and `hbstop`, which quits it. If you changed the port in
settings, change `8484` to match.

**Linux / macOS** - add to `~/.bashrc` or `~/.zshrc`, then open a new terminal
(on macOS, replace `xdg-open` with `open`):

```sh
hb() {
  if curl -s -o /dev/null --max-time 2 http://127.0.0.1:8484; then
    (xdg-open http://127.0.0.1:8484 >/dev/null 2>&1 &)
  else
    mkdir -p ~/.config/harbor
    (nohup harbor > ~/.config/harbor/harbor.log 2>&1 &)
  fi
}
alias hbstop='pkill -x harbor'
```

**Windows** - create and open your PowerShell profile:

```powershell
if (!(Test-Path $PROFILE)) { New-Item -ItemType File -Force $PROFILE | Out-Null }
notepad $PROFILE
```

Add this, save, and open a new terminal:

```powershell
function hb {
  if (Get-Process harbor -ErrorAction SilentlyContinue) {
    Start-Process "http://127.0.0.1:8484"
  } else {
    Start-Process harbor -WindowStyle Hidden
  }
}
function hbstop { Stop-Process -Name harbor }
```

If PowerShell says running scripts is disabled, allow your own profile once with
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.

### Build from source

Needs Rust:

```sh
cargo install --path .        # any OS - installs `harbor` into ~/.cargo/bin
harbor                       # opens http://127.0.0.1:8484
```

Torrents need the rqbit engine on your `PATH`:

```sh
cargo install rqbit --locked
```

## Configuration

Settings live in `~/.config/harbor/config.json` (editable from the UI gear
icon). Queue state is in `state.json` next to it; history, stats, feeds and
watched searches are stored alongside as `history.json`, `stats.json`,
`feeds.json` and `watches.json`.

Destinations are just SSH targets:

| field | meaning |
|-------|---------|
| name  | label shown in the destination picker |
| host  | `ssh` host (anything in `~/.ssh/config` works) |
| path  | remote directory |
| proxy | optional `ProxyCommand`, e.g. `nc -x 127.0.0.1:1055 %h %p` for a userspace Tailscale SOCKS proxy |

Transfers use `ssh host "cat > file"`, so they work even on minimal hosts
(OpenWrt routers etc.) that have no SFTP subsystem.

## HTTP API

| endpoint | purpose |
|----------|---------|
| `GET /api/state` | tasks, torrents, settings, speed, feeds, watches, history, stats, schedule state |
| `POST /api/add` | `{"urls": ["…"], "dest": "nas", "dir": "…", "force": false}` - resolves share links, applies auto-sort and duplicate checks (`force: true` overrides duplicates) |
| `POST /api/task/:id/:action` | `pause` `resume` `cancel` `retry` `redownload` |
| `POST /api/torrent` | `{"magnet": "…"}` or `{"torrent_b64": "…"}` |
| `POST /api/torrent/:id/:action` | `pause` `resume` |
| `GET /api/torrent/:id/detail` | rqbit details, peer stats and transfer stats |
| `GET /api/torrent/:id/stream/:idx` | range-capable stream proxy for in-browser playback |
| `POST /api/search` | `{"query": "…", "category": "movies"}` - torrent meta-search |
| `POST /api/feeds` | save RSS/Atom feeds, rules and poll settings |
| `POST /api/feeds/check` | run a feed poll now |
| `POST /api/watches` | save watched searches |
| `POST /api/watches/check` | `{"id": "…"}` - check one watch now |
| `POST /api/subtitles/search` | `{"query": "…", "language": "en", "season": 1, "episode": 2}` |
| `POST /api/subtitles/download` | `{"url": "…", "name": "file.srt", "dir": "…"}` |
| `POST /api/verify` | check finished files for missing/changed files |
| `GET /api/backup` | export settings and app data as JSON |
| `POST /api/restore` | restore a backup JSON document |
| `POST /api/settings` | full settings object |
| `POST /api/dest/test` | check SSH reachability of a destination |

The RSS rules, search providers, share-link resolver and subtitle clients are
original Rust implementations; new modules are portable re-thinks of ideas
popularised by Maglev, not copied code (Maglev is GPL-3.0 while Harbor is MIT).
