# TydeWorker

A media worker for [TeleTyde](https://github.com/smog-grafton/nextyde). It asks the TeleTyde coordinator for work over HTTPS, moves or processes one file at a time per lane, and reports back. The coordinator never connects to the worker.

It does two kinds of work:

- **Storage migration.** Copies an original MP4 from one bucket to another in a single pass, without changing a byte. The file is read, hashed, checked and uploaded at the same time, so it never lands on this server's disk. The coordinator names a policy per job: `relaxed` copies every playable MP4 as it is, `strict` (the default) also wants a tidy layout and a known length.
- **Ordinary jobs.** Downloads a source, then passes it through, remuxes it or encodes it on the CPU, following TeleTyde's processing contract. An NVIDIA encoder is used only where one is present and proven.

## Run one

On your computer, create the worker's private configuration. This makes a new token and a monitor password, and writes them to owner-only files under `private/`:

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m app.localtyde.provision worker03 --monitor-url https://worker03.example.com
```

It prints the three files it made: the settings to import into the host, the token fingerprint to add to TeleTyde, and the monitor sign-in.

- **Coolify:** follow [docs/coolify.md](docs/coolify.md).
- **Any Docker host:** `WORKER_ENV=private/worker03/worker.env docker compose -p worker03 up -d --build`. The monitor listens on `127.0.0.1:8766`.

Another worker needs only another ID, its own generated files and its own volume. The image is the same.

## Check it

```bash
python -m app.localtyde.cli doctor
```

Doctor checks the volume, media tools, disk, memory, sign-in and coordinator. It never prints a secret or takes a job.

| Address | What it is |
|---|---|
| `/` | Monitor: lanes, speed, resources, failures, history, pause and drain. Needs a sign-in. |
| `/health` | Process liveness. Public, and says nothing else. |
| `/api/ready` | Whether the worker is running and connected. Needs a sign-in. |

## How it protects the work

- **One owner.** Two processes cannot share a worker's state. During a deploy the new container stands by until the old one lets go.
- **Clean stops.** On SIGTERM it takes no new work, gives running jobs `LOCALTYDE_DRAIN_SECONDS`, then keeps their progress for the next start. A resumed migration re-reads the original and resends only the parts that are missing or do not match.
- **Original bytes.** A migration stops if the source's size, ETag or modification date changes, if it is not a complete MP4 with a video track, or if it is really a web page. TeleTyde then reads the stored object back and compares its SHA-256.
- **Room to breathe.** New work waits while free disk or memory is below the reserve. Losing the coordinator causes reconnect attempts, never a restart loop.
- **Pauses that last.** Pause and drain in the monitor survive restarts and deploys.

## Develop

```bash
.venv/bin/python -m pytest -q
```

Tests need FFmpeg on `PATH`. They use local fakes for the coordinator, source and storage, and ignore your `env.local`. CI also builds the image and runs it without a GPU, without a coordinator and with a read-only filesystem.

Settings are listed in [docs/configuration.md](docs/configuration.md). `env.local`, `private/`, sessions and databases are ignored by Git and by the image build, and `tests/test_release.py` fails if one is ever tracked.
