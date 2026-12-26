# Deploy a worker with Coolify

This guide uses Worker 02 at `https://worker02.nara24fm.com`. For another worker, change the ID and address. The image and steps stay the same.

You need an existing Coolify, a Linux amd64 server and a DNS name. Do not install Coolify on the worker server.

## 1. Prepare the server

1. Point an `A` record for `worker02.nara24fm.com` at the server.
2. In your existing Coolify, open **Servers**, add this server over SSH and validate it. Coolify installs Docker and its proxy.
3. In the server's firewall, allow inbound 22, 80 and 443 only. Port 8766 stays closed: the proxy reaches the container over Docker's network.

## 2. Create the private files

On your computer, in this project:

```bash
python -m app.localtyde.provision worker02 --output env.local --monitor-url https://worker02.nara24fm.com
```

Running it again keeps the existing credentials. It leaves you with:

| File | Use |
|---|---|
| `env.local` | Paste into Coolify, step 3. |
| `private/worker02/coordinator-token-hash.json` | Add to TeleTyde, step 5. |
| `private/worker02/monitor-login.txt` | Your monitor sign-in. |

## 3. Create the application

Add a resource on the new server from this Git repository, branch `main`, then set:

| Coolify setting | Value |
|---|---|
| Build pack | **Dockerfile**, base directory `/`, location `/Dockerfile` |
| Domains | `https://worker02.nara24fm.com` |
| Ports Exposes | `8766` |
| Port mappings | empty |
| Persistent Storage | **Volume Mount**, name `data`, destination `/data`, source path empty |
| Healthcheck | disabled in the dashboard, so the image's own check is used |
| Advanced, Stop grace period | `40` seconds |
| Advanced, Container naming | **Generated name (rolling updates)** |
| Custom Docker options | `--read-only --tmpfs /tmp --cap-drop=ALL --security-opt=no-new-privileges:true` |

Under **Environment Variables**, open **Developer view**, paste the whole of `env.local` and save. Then confirm in Normal view that these three are **Not available during build**: `LOCALTYDE_WORKER_TOKEN`, `LOCALTYDE_MONITOR_PASSWORD_HASH` and `LOCALTYDE_MONITOR_SESSION_SECRET`. The `# coolify:` lines in the file set this. An older Coolify ignores them, so turn off **Build Variable** by hand there.

Use a volume mount. If you must use a directory on the server instead, run `sudo chown 10001:10001 <directory>` first, because the worker does not run as root.

## 4. Deploy and check

Deploy, then open the application's **Terminal**:

```bash
python -m app.localtyde.cli doctor
```

Expect `Ready to run.` The coordinator line says `ok` once TeleTyde answers. Then:

- `https://worker02.nara24fm.com/health` returns `{"status":"ok"}`.
- `https://worker02.nara24fm.com` asks you to sign in.
- The monitor shows **Not connected** until step 5. That is expected, and the container keeps running.

## 5. Authorize it in TeleTyde

In TeleTyde's own Coolify application, edit two variables and redeploy.

1. `TELESCOPE_EXTERNAL_WORKER_TOKEN_HASHES` is one JSON object with an entry per worker. **Add** Worker 02's entry and keep all others. Replacing the map would lock out the Windows worker. To merge safely, save the live value to a private file and run:

   ```bash
   python -m app.localtyde.provision merge --current current-map.json --add private/worker02/coordinator-token-hash.json
   ```

2. `TELESCOPE_MIGRATION_WORKERS` lists the workers allowed to migrate storage, and their limits: `{"worker02":{"transfers":2,"ordinary":1}}`.

Migration itself stays off until TeleTyde has `TELESCOPE_MIGRATION_ENABLED=true`. Within a minute the monitor shows **Connected to TeleTyde**.

## Everyday use

**Pause** stops new work and lets running jobs finish. **Drain** does the same and tells you when the worker is empty, which is the right choice before maintenance. Both last until you press **Resume**.

**Update:** deploy from Coolify at any time. The new container stands by until the old one stops, then continues its unfinished jobs.

**Roll back:** redeploy the previous image in Coolify. The volume stays compatible.

**Another worker:** repeat this guide with a new ID on another server, or as a second application with its own volume. Never give two running workers the same ID or token.

**Lost password:** run the helper with `--rotate-password`, paste the new hash into Coolify and restart.

## When something is wrong

| You see | Do this |
|---|---|
| `Configuration problem: …` and the container stops | Correct the variable it names. |
| `… is not writable by user 10001` | Use a volume mount, or fix the directory's owner as in step 3. |
| `… is not on a persistent volume` | Add the `/data` mount. Without it, a deploy loses job state. |
| **Not connected**, and TeleTyde answers | The token's entry is missing or different in TeleTyde's map. Merge it again. |
| **New work waits because the disk** (or **memory**) **is close to its reserve** | Work resumes by itself when there is room. Check what else uses the server. |
| **Standing by** for more than a few minutes | Another container still uses the same volume. Stop the old one. |
| `No available server` from the proxy | Check that **Ports Exposes** is `8766` and the container is healthy. |
