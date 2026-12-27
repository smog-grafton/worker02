from __future__ import annotations

import os
import re
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values

from app.localtyde.auth import hash_password

PROJECT_ROOT = Path(__file__).resolve().parents[2]
# Set LOCALTYDE_ENV_FILE to another file, or to an empty value to use only the
# process environment. A container receives its settings from the host.
_configured_file = os.getenv("LOCALTYDE_ENV_FILE")
ENV_FILE = PROJECT_ROOT / "env.local" if _configured_file is None else Path(_configured_file or os.devnull)

# Process values win. A blank process value does not hide one in the file.
if ENV_FILE.is_file():
    for _key, _value in dotenv_values(ENV_FILE, encoding="utf-8-sig").items():
        if _value is not None and not (os.getenv(_key) or "").strip():
            os.environ[_key] = _value

GIB = 1024 ** 3
WORKER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
LOOPBACK = {"127.0.0.1", "localhost", "::1"}


class ConfigurationError(ValueError):
    """The environment cannot run a worker. The message never contains a secret."""


def inspect_telethon_session(path: Path) -> dict:
    """Read session shape and authorization presence without exposing key data."""
    result = {"exists": path.is_file(), "recognized": False, "authorized": False}
    if not result["exists"]:
        return result
    try:
        uri = path.resolve().as_uri() + "?mode=ro"
        with sqlite3.connect(uri, uri=True, timeout=2) as db:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "sessions" in tables:
                columns = {row[1] for row in db.execute("PRAGMA table_info(sessions)")}
                if {"auth_key", "dc_id"} <= columns:
                    result["recognized"] = True
                    row = db.execute("SELECT dc_id, length(auth_key) FROM sessions LIMIT 1").fetchone()
                    result["authorized"] = bool(row and row[0] and row[1])
    except (OSError, sqlite3.Error, ValueError):
        pass
    return result


def _bool(name: str, default: bool) -> bool:
    value = (os.getenv(name) or "").strip().lower()
    return default if not value else value in {"1", "true", "yes", "on"}


def _int(name: str, default: int, minimum: int = 1, maximum: int | None = None) -> int:
    raw = (os.getenv(name) or "").strip()
    try:
        value = int(raw) if raw else default
    except ValueError:
        raise ConfigurationError(f"{name} must be a whole number") from None
    if value < minimum or (maximum is not None and value > maximum):
        limit = f"at least {minimum}" if maximum is None else f"between {minimum} and {maximum}"
        raise ConfigurationError(f"{name} must be {limit}")
    return value


def foreign_path(value: str, platform: str = sys.platform) -> bool:
    """A path copied from another operating system would silently create a wrong folder."""
    if platform == "win32":
        return False
    if re.match(r"[A-Za-z]:[\\/]?", value) or "\\" in value or "%" in value or value.lower().endswith(".exe"):
        return True
    return platform != "darwin" and value.startswith(("/Users/", "/Applications/", "/Volumes/", "/opt/homebrew/"))


def _path(name: str, default: Path) -> Path:
    raw = (os.getenv(name) or "").strip()
    if raw and foreign_path(raw):
        raise ConfigurationError(f"{name} holds a path from another operating system. Use a path on this server.")
    path = Path(raw).expanduser() if raw else default
    if not path.is_absolute():
        raise ConfigurationError(f"{name} must be an absolute path")
    return path.resolve()


def _binary(name: str) -> str | None:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return None  # Resolved from PATH.
    if foreign_path(raw):
        raise ConfigurationError(f"{name} points at a tool from another operating system. Leave it blank to use PATH.")
    if ("/" in raw or "\\" in raw) and not (Path(raw).is_file() and os.access(raw, os.X_OK)):
        raise ConfigurationError(f"{name} is not an executable file on this server")
    return raw


def data_root() -> Path:
    """One persistent root. Every worker ID gets its own folder below it."""
    if (os.getenv("LOCALTYDE_DATA_ROOT") or "").strip():
        return _path("LOCALTYDE_DATA_ROOT", Path("/data"))
    if os.name == "nt" and os.getenv("LOCALAPPDATA"):
        return Path(os.environ["LOCALAPPDATA"]) / "LocalTyde"
    return Path.home() / ".local" / "share" / "localtyde"


def display_name(worker_id: str) -> str:
    words = re.sub(r"(?<=[A-Za-z])(?=\d)|[-_.]+", " ", worker_id).split()
    return " ".join(word[:1].upper() + word[1:] for word in words)


@dataclass(frozen=True, slots=True)
class LocalTydeSettings:
    app_name: str
    app_role: str
    enabled: bool
    worker_id: str
    coordinator_url: str
    worker_token: str | None
    protocol_version: int
    heartbeat_seconds: int
    poll_interval_seconds: int
    lease_seconds: int
    video_encoder: str
    prefer_gpu: bool
    allow_cpu_fallback: bool
    max_active_jobs: int
    max_gpu_jobs: int
    max_cpu_jobs: int
    max_downloads: int
    max_uploads: int
    max_remux_jobs: int
    disk_reserve_mb: int
    auto_start: bool
    accept_jobs: bool
    home: Path
    state_db: Path
    work_dir: Path
    session_dir: Path
    log_dir: Path
    dashboard_host: str
    dashboard_port: int
    max_source_bytes: int
    media_threads: int
    part_size_mb: int
    video_timeout_seconds: int
    cpu_threads_per_encode: int
    ffmpeg_binary: str | None
    ffprobe_binary: str | None
    handbrake_binary: str | None
    nvdec_enabled: bool
    nvenc_cq_by_rf: dict[int, int]
    tg_api_id: int | None
    tg_api_hash: str | None
    tg_phone: str | None
    transfer_mode: str = "auto"
    range_size_mb: int = 32
    upload_lanes: int = 2
    display_name: str = ""
    migration_enabled: bool = False
    migration_slots: int = 2
    ordinary_slots: int = 3
    memory_reserve_mb: int = 1024
    drain_seconds: int = 25
    takeover_seconds: int = 300
    monitor_username: str = "operator"
    monitor_password_hash: str | None = None
    monitor_session_secret: str | None = None
    monitor_url: str | None = None

    @classmethod
    def load(cls) -> "LocalTydeSettings":
        worker_id = (os.getenv("LOCALTYDE_WORKER_ID") or "").strip()
        if not WORKER_ID.fullmatch(worker_id):
            raise ConfigurationError("Set LOCALTYDE_WORKER_ID to this worker's unique ID (letters, numbers, dot, dash or underscore)")
        home = _path("LOCALTYDE_HOME", data_root() / worker_id)
        cq_values: dict[int, int] = {}
        for pair in filter(None, (os.getenv("LOCALTYDE_NVENC_CQ_MAP") or "").strip().split(",")):
            key, sep, value = pair.partition(":")
            if sep:
                rf, cq = int(key.strip()), int(value.strip())
                if not 18 <= rf <= 30 or not 0 <= cq <= 51:
                    raise ConfigurationError("LOCALTYDE_NVENC_CQ_MAP entries must be RF 18..30 and CQ 0..51")
                cq_values[rf] = cq
        api_id = (os.getenv("TG_API_ID") or "").strip()
        mode = (os.getenv("LOCALTYDE_TRANSFER_MODE") or "auto").strip().lower()
        if mode not in {"original", "single", "dual", "auto"}:
            raise ConfigurationError("LOCALTYDE_TRANSFER_MODE must be original, single, dual or auto")
        migration = _bool("LOCALTYDE_MIGRATION_ENABLED", False)
        active = _int("LOCALTYDE_MAX_ACTIVE_JOBS", 3, 1, 6)
        url = (os.getenv("LOCALTYDE_COORDINATOR_URL") or "https://teletyde.nara24fm.com").strip().rstrip("/")
        if not url.startswith("https://"):
            raise ConfigurationError("LOCALTYDE_COORDINATOR_URL must be an https:// origin")
        password = (os.getenv("LOCALTYDE_MONITOR_PASSWORD") or "").strip()
        return cls(
            transfer_mode=mode,
            range_size_mb=min(128, _int("LOCALTYDE_RANGE_SIZE_MB", 32)),
            upload_lanes=min(2, _int("LOCALTYDE_UPLOAD_LANES", 2)),
            app_name=os.getenv("APP_NAME") or "TydeWorker",
            app_role=os.getenv("APP_ROLE") or "external_worker",
            enabled=_bool("LOCALTYDE_ENABLED", True),
            worker_id=worker_id,
            display_name=((os.getenv("LOCALTYDE_DISPLAY_NAME") or "").strip() or display_name(worker_id))[:255],
            coordinator_url=url,
            worker_token=(os.getenv("LOCALTYDE_WORKER_TOKEN") or "").strip() or None,
            protocol_version=_int("LOCALTYDE_PROTOCOL_VERSION", 1, 1, 1),
            heartbeat_seconds=_int("LOCALTYDE_HEARTBEAT_SECONDS", 15, 5, 45),
            poll_interval_seconds=_int("LOCALTYDE_POLL_INTERVAL_SECONDS", 5),
            lease_seconds=_int("LOCALTYDE_LEASE_SECONDS", 120, 30),
            video_encoder=(os.getenv("LOCALTYDE_VIDEO_ENCODER") or "auto").strip().lower(),
            prefer_gpu=_bool("LOCALTYDE_PREFER_GPU", True),
            allow_cpu_fallback=_bool("LOCALTYDE_ALLOW_CPU_FALLBACK", True),
            max_active_jobs=active,
            max_gpu_jobs=_int("LOCALTYDE_MAX_GPU_JOBS", 1, 0, 3),
            max_cpu_jobs=_int("LOCALTYDE_MAX_CPU_JOBS", 1, 0, 2),
            max_downloads=_int("LOCALTYDE_MAX_DOWNLOADS", 2, 1, 4),
            max_uploads=_int("LOCALTYDE_MAX_UPLOADS", 2, 1, 4),
            max_remux_jobs=_int("LOCALTYDE_MAX_REMUX_JOBS", 2, 1, 4),
            migration_enabled=migration,
            migration_slots=_int("LOCALTYDE_MIGRATION_SLOTS", 2, 0, 4),
            ordinary_slots=_int("LOCALTYDE_ORDINARY_SLOTS", 1 if migration else active, 0, 6),
            disk_reserve_mb=_int("LOCALTYDE_DISK_RESERVE_MB", 15360, 0),
            memory_reserve_mb=_int("LOCALTYDE_MEMORY_RESERVE_MB", 1024, 0),
            drain_seconds=_int("LOCALTYDE_DRAIN_SECONDS", 25, 0, 3600),
            takeover_seconds=_int("LOCALTYDE_TAKEOVER_SECONDS", 300, 0, 86400),
            auto_start=_bool("LOCALTYDE_AUTO_START", False),
            accept_jobs=_bool("LOCALTYDE_ACCEPT_JOBS", False),
            home=home,
            state_db=_path("LOCALTYDE_STATE_DB", home / "state" / "localtyde.sqlite3"),
            work_dir=_path("LOCALTYDE_WORK_DIR", home / "work"),
            session_dir=_path("LOCALTYDE_SESSION_DIR", home / "sessions"),
            log_dir=_path("LOCALTYDE_LOG_DIR", home / "logs"),
            dashboard_host=(os.getenv("LOCALTYDE_DASHBOARD_HOST") or "127.0.0.1").strip(),
            dashboard_port=_int("LOCALTYDE_DASHBOARD_PORT", 8766, 1, 65535),
            max_source_bytes=_int("LOCALTYDE_MAX_SOURCE_BYTES", 100 * GIB),
            media_threads=_int("LOCALTYDE_MEDIA_THREADS", 2),
            part_size_mb=_int("LOCALTYDE_MULTIPART_PART_SIZE_MB", 32, 5, 128),
            video_timeout_seconds=_int("LOCALTYDE_VIDEO_TIMEOUT_SECONDS", 21600),
            cpu_threads_per_encode=_int("LOCALTYDE_CPU_THREADS_PER_ENCODE", 2),
            ffmpeg_binary=_binary("FFMPEG_BINARY"),
            ffprobe_binary=_binary("FFPROBE_BINARY"),
            handbrake_binary=_binary("HANDBRAKE_BINARY"),
            nvdec_enabled=_bool("LOCALTYDE_NVDEC_ENABLED", True),
            nvenc_cq_by_rf=cq_values,
            tg_api_id=int(api_id) if api_id.isdigit() else None,
            tg_api_hash=(os.getenv("TG_API_HASH") or "").strip() or None,
            tg_phone=(os.getenv("TG_PHONE") or "").strip() or None,
            monitor_username=(os.getenv("LOCALTYDE_MONITOR_USERNAME") or "operator").strip(),
            # A plain password wins. Only its hash stays in memory with the settings.
            monitor_password_hash=hash_password(password) if password
            else (os.getenv("LOCALTYDE_MONITOR_PASSWORD_HASH") or "").strip() or None,
            monitor_session_secret=(os.getenv("LOCALTYDE_MONITOR_SESSION_SECRET") or "").strip() or None,
            monitor_url=(os.getenv("LOCALTYDE_MONITOR_URL") or "").strip().rstrip("/") or None,
        )

    @property
    def cpu_only(self) -> bool:
        return self.max_gpu_jobs == 0 or self.video_encoder in {"cpu", "libx264", "x264"}

    @property
    def can_encode(self) -> bool:
        return self.max_cpu_jobs > 0 or not self.cpu_only

    def prepare_directories(self) -> None:
        """Create the worker's own folders and prove that this user can write to them."""
        for path in dict.fromkeys((self.home, self.state_db.parent, self.work_dir, self.session_dir, self.log_dir)):
            try:
                path.mkdir(parents=True, exist_ok=True)
                probe = path / f".write-check-{os.getpid()}"
                probe.write_bytes(b"")
                probe.unlink()
            except OSError as exc:
                user = f"user {os.getuid()}:{os.getgid()}" if hasattr(os, "getuid") else "this user"
                raise ConfigurationError(
                    f"{path} is not writable by {user} ({exc.strerror}). Fix the ownership of the mounted volume.") from exc

    @property
    def telegram_session_path(self) -> Path:
        # Telethon appends `.session`. The path stays in the worker's own folder.
        path = _path("LOCALTYDE_TELEGRAM_SESSION_PATH", self.session_dir / "localtyde_worker")
        return path.with_suffix("") if path.suffix.lower() == ".session" else path

    @property
    def telegram_session_authorized(self) -> bool:
        session_file = Path(str(self.telegram_session_path) + ".session")
        return bool(inspect_telethon_session(session_file)["authorized"])
