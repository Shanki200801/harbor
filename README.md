# Harbor

[![release](https://img.shields.io/github/v/release/Shanki200801/harbor?color=3cc8f0)](https://github.com/Shanki200801/harbor/releases)
[![CI](https://github.com/Shanki200801/harbor/actions/workflows/release.yml/badge.svg)](https://github.com/Shanki200801/harbor/actions/workflows/release.yml)
[![license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

A small, fast download manager in Rust with a built-in web UI. Think XDM, but
tiny, and able to drop finished files straight onto your NAS or any other
SSH-reachable machine on your tailnet.

No Electron. One binary + one HTML page.

![Harbor UI](docs/ui.png)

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
- **Web UI** - dark, keyboard friendly, drag & drop `.torrent`, pause / resume /
  cancel / retry.

## Install

Prebuilt binaries for macOS (arm64 / x64), Linux (x64) and Windows (x64) are
attached to every release on GitHub. Or build it yourself (needs Rust):

```sh
cargo install --path .        # any OS - installs `harbor` into ~/.cargo/bin
harbor                       # opens http://127.0.0.1:8484
```

Windows: `harbor.exe` works as-is; pushing to remote devices uses the built-in
OpenSSH client. Torrents need the engine on your `PATH`:

```sh
cargo install rqbit --locked
```

## Configuration

Settings live in `~/.config/harbor/config.json` (editable from the UI gear
icon). Queue state is in `state.json` next to it.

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
| `GET /api/state` | tasks, torrents, settings, speed |
| `POST /api/add` | `{"urls": ["…"], "dest": "nas", "dir": "…"}` |
| `POST /api/task/:id/:action` | `pause` `resume` `cancel` `retry` |
| `POST /api/torrent` | `{"magnet": "…"}` or `{"torrent_b64": "…"}` |
| `POST /api/torrent/:id/:action` | `pause` `resume` |
| `POST /api/settings` | full settings object |
| `POST /api/dest/test` | check SSH reachability of a destination |
