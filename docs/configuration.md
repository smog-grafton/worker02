# Configuration

Every setting is an environment variable. [`.env.example`](../.env.example) is the template, and `python -m app.localtyde.provision` fills it in. A wrong value stops the worker at startup and names the variable.

On a developer machine the worker also reads `env.local` in the project folder. Process variables win over the file. `LOCALTYDE_ENV_FILE` points at another file, and an empty value turns the file off, which is what the image does.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `LOCALTYDE_WORKER_ID` | required | Unique ID. Names the state folder, lock and token. |
| `LOCALTYDE_DISPLAY_NAME` | from the ID | Name in the monitor and in TeleTyde. |
| `LOCALTYDE_COORDINATOR_URL` | `https://teletyde.nara24fm.com` | TeleTyde. HTTPS only. |
| `LOCALTYDE_WORKER_TOKEN` | required | This worker's bearer token. TeleTyde holds only its SHA-256. |
| `LOCALTYDE_MONITOR_URL` | blank | Public HTTPS address of the monitor. Requests from other origins are refused. |
| `LOCALTYDE_DASHBOARD_HOST`, `LOCALTYDE_DASHBOARD_PORT` | `127.0.0.1`, `8766` | Listening address. The image uses `0.0.0.0`, which requires a sign-in. |
| `LOCALTYDE_MONITOR_USERNAME`, `LOCALTYDE_MONITOR_PASSWORD` | `operator`, blank | Monitor account. Change the password here and restart. |
| `LOCALTYDE_MONITOR_PASSWORD_HASH` | blank | A scrypt hash instead of the plain password. Ignored when `LOCALTYDE_MONITOR_PASSWORD` is set. |
| `LOCALTYDE_MONITOR_SESSION_SECRET` | blank | Signs monitor sessions. |
| `LOCALTYDE_DATA_ROOT` | `/data` in the image | Everything the worker writes goes to `<root>/<worker ID>`. |
| `LOCALTYDE_ENABLED` | `true` | `false` refuses to start. |
| `LOCALTYDE_ACCEPT_JOBS` | `false` | Whether a brand-new worker takes work. Later, the monitor's choice wins. |
| `LOCALTYDE_MIGRATION_ENABLED` | `false` | Offers this worker for storage migration. |
| `LOCALTYDE_MIGRATION_SLOTS` | `2` | Migrations at once, up to 4. |
| `LOCALTYDE_ORDINARY_SLOTS` | `1` with migration | Ordinary jobs at once. `0` makes a migration-only worker. |
| `LOCALTYDE_MAX_ACTIVE_JOBS` | `3` | Total across both kinds. |
| `LOCALTYDE_MAX_CPU_JOBS` | `1` | CPU encodes at once. `0` turns encoding off. |
| `LOCALTYDE_MAX_GPU_JOBS` | `1` | `0` skips every GPU probe. |
| `LOCALTYDE_VIDEO_ENCODER` | `auto` | `cpu`, `nvenc` or `auto`. |
| `LOCALTYDE_CPU_THREADS_PER_ENCODE`, `LOCALTYDE_MEDIA_THREADS` | `2`, `2` | Threads per encode and per media check. |
| `LOCALTYDE_MULTIPART_PART_SIZE_MB` | `32` | Upload part size. One migration holds up to four parts in memory. |
| `LOCALTYDE_DISK_RESERVE_MB` | `15360` | New work waits below this much free disk. |
| `LOCALTYDE_MEMORY_RESERVE_MB` | `1024` | New work waits below this much available memory. |
| `LOCALTYDE_DRAIN_SECONDS` | `25` | Time for running work after SIGTERM. Keep it below the host's stop grace period. |
| `LOCALTYDE_TAKEOVER_SECONDS` | `300` | How long a new process waits for the old one. |
| `LOCALTYDE_MAX_SOURCE_BYTES` | 100 GiB | Largest source accepted. |
| `LOCALTYDE_VIDEO_TIMEOUT_SECONDS` | `21600` | Longest encode. |
| `LOCALTYDE_TRANSFER_MODE` | `auto` | `auto`, `dual`, `single`, or `original` for the worker's own Telegram session. |
| `LOCALTYDE_MAX_DOWNLOADS`, `LOCALTYDE_MAX_UPLOADS`, `LOCALTYDE_MAX_REMUX_JOBS` | `2`, `2`, `2` | Lanes inside ordinary jobs. |
| `LOCALTYDE_RANGE_SIZE_MB`, `LOCALTYDE_UPLOAD_LANES` | `32`, `2` | Download range size and parallel parts. |
| `LOCALTYDE_HEARTBEAT_SECONDS`, `LOCALTYDE_POLL_INTERVAL_SECONDS`, `LOCALTYDE_LEASE_SECONDS` | `15`, `5`, `120` | Coordinator timing. |
| `LOCALTYDE_PREFER_GPU`, `LOCALTYDE_ALLOW_CPU_FALLBACK`, `LOCALTYDE_NVDEC_ENABLED`, `LOCALTYDE_NVENC_CQ_MAP` | GPU machines only | NVIDIA behaviour. |
| `FFMPEG_BINARY`, `FFPROBE_BINARY`, `HANDBRAKE_BINARY` | from `PATH` | Tool overrides. |
| `LOCALTYDE_HOME`, `LOCALTYDE_STATE_DB`, `LOCALTYDE_WORK_DIR`, `LOCALTYDE_SESSION_DIR`, `LOCALTYDE_LOG_DIR` | below the data root | Separate locations, if you need them. |
| `LOCALTYDE_TELEGRAM_SESSION_PATH`, `TG_API_ID`, `TG_API_HASH`, `TG_PHONE` | blank | Only for `LOCALTYDE_TRANSFER_MODE=original`. Leave them off servers. |
| `APP_NAME`, `APP_ROLE`, `LOCALTYDE_PROTOCOL_VERSION`, `LOCALTYDE_AUTO_START`, `LOG_LEVEL` | fixed | Rarely changed. `LOG_LEVEL` defaults to `INFO`. |

## Where files go

With `LOCALTYDE_DATA_ROOT=/data` and `LOCALTYDE_WORKER_ID=worker03`:

| What | Windows LocalTyde | Linux worker |
|---|---|---|
| Code | the project folder | `/app` |
| Data root | `%LOCALAPPDATA%\LocalTyde` | `/data/worker03` |
| Jobs, checkpoints and receipts | `state\localtyde.sqlite3` | `/data/worker03/state/localtyde.sqlite3` |
| Temporary media | `work\` | `/data/worker03/work` |
| Instance lock | `worker.lock` | `/data/worker03/worker.lock` |
| Telegram session, `original` mode only | `sessions\` | `/data/worker03/sessions` |
| Logs | `logs\` | standard output |
| FFmpeg, FFprobe, HandBrakeCLI | full paths to `.exe` files | `/usr/bin`, found on `PATH` |
| Start command | PowerShell scripts | `python -m app.localtyde.cli run` |

A Windows or macOS path in any setting stops a Linux worker at startup.

## Moving from a combined TeleTyde file

An old `env.local` may also hold TeleTyde's own settings. A worker needs none of them, and they should not be on its server:

| Old names | On a worker |
|---|---|
| `LOCALTYDE_*` | Kept, except the machine-specific paths and tools above |
| `LOCALTYDE_SERVER_URL`, `LOCALTYDE_LEASE_RENEW_INTERVAL_SECONDS` | Removed. Nothing read them. |
| `TG_*`, `TELEGRAM_SESSION_KEY` | Removed. TeleTyde relays Telegram files. |
| `CONTABO_*`, `CLOUDFLARE_R2_*` | Removed. TeleTyde signs each upload. |
| `PORTAL_*`, `WORKER_API_TOKEN`, `TELESCOPE_*` | Removed. Coordinator only. |
| `CDN_*`, `TEMP_*`, `VIDEO_PREP_*`, `WEB_*`, `DB_PATH`, `PORT` and other TeleTyde names | Removed. Coordinator only. |

## Credentials

```bash
# Create, or safely run again: existing values are kept.
python -m app.localtyde.provision worker03 --monitor-url https://worker03.example.com
# A new monitor password only.
python -m app.localtyde.provision worker03 --rotate-password
# A new token, session secret and password. Update TeleTyde at the same time.
python -m app.localtyde.provision worker03 --rotate
```

TeleTyde authorizes workers through one JSON map, `TELESCOPE_EXTERNAL_WORKER_TOKEN_HASHES`. Add the new worker's entry and keep every other one. The helper does that safely from a copy of the live value:

```bash
python -m app.localtyde.provision merge --current current-map.json --add private/worker03/coordinator-token-hash.json
```

It refuses to change another worker's entry or to reuse a token.
