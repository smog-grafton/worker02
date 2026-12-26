from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any


class _ClosingConnection(sqlite3.Connection):
    """SQLite's context manager commits but does not close the file handle."""
    def __exit__(self, exc_type, exc_value, traceback):
        try:
            return super().__exit__(exc_type, exc_value, traceback)
        finally:
            self.close()


class LocalTydeState:
    """Durable local execution checkpoints and completion outbox."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS worker_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS executions (
                    job_id TEXT NOT NULL,
                    attempt_id TEXT NOT NULL,
                    worker_id TEXT NOT NULL,
                    lease_id TEXT NOT NULL,
                    lease_expires_at REAL NOT NULL,
                    status TEXT NOT NULL,
                    job_json TEXT NOT NULL,
                    checkpoint_json TEXT NOT NULL DEFAULT '{}',
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (job_id, attempt_id)
                );
                CREATE UNIQUE INDEX IF NOT EXISTS one_active_execution_per_job
                    ON executions(job_id)
                    WHERE status NOT IN ('COMPLETED','FAILED','RELEASED','CANCELLED','STALE');
                CREATE TABLE IF NOT EXISTS completion_outbox (
                    attempt_id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL,
                    lease_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at REAL NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    acknowledged_at REAL
                );
                CREATE TABLE IF NOT EXISTS stage_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    attempt_id TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    data_json TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS stage_events_attempt ON stage_events(attempt_id, id);
                CREATE INDEX IF NOT EXISTS executions_recent ON executions(updated_at);
            """)

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None, factory=_ClosingConnection)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def get_setting(self, key: str, default: Any = None) -> Any:
        with self._connect() as db:
            row = db.execute("SELECT value FROM worker_settings WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def set_setting(self, key: str, value: Any) -> None:
        now = time.time()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO worker_settings(key,value,updated_at) VALUES(?,?,?) "
                       "ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",
                       (key, json.dumps(value), now))
            db.commit()

    def record_claim(self, job: dict[str, Any], worker_id: str) -> None:
        required = ("job_id", "attempt_id", "lease_id", "lease_expires_at")
        if any(job.get(key) in (None, "") for key in required):
            raise ValueError("Claim response is missing job, attempt, or lease identity")
        now = time.time()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT status FROM executions WHERE job_id=? AND attempt_id=?",
                                  (str(job["job_id"]), str(job["attempt_id"]))).fetchone()
            if existing:
                db.commit()
                return
            active = db.execute("SELECT attempt_id FROM executions WHERE job_id=? AND status NOT IN "
                                "('COMPLETED','FAILED','RELEASED','CANCELLED','STALE')",
                                (str(job["job_id"]),)).fetchone()
            if active:
                db.rollback()
                raise RuntimeError(f"Job {job['job_id']} already has active local attempt {active['attempt_id']}")
            db.execute("INSERT INTO executions(job_id,attempt_id,worker_id,lease_id,lease_expires_at,status,job_json,created_at,updated_at) "
                       "VALUES(?,?,?,?,?,'CLAIMED',?,?,?)",
                       (str(job["job_id"]), str(job["attempt_id"]), worker_id, str(job["lease_id"]),
                        float(job["lease_expires_at"]), json.dumps(job, separators=(",", ":")), now, now))
            db.commit()

    def update_execution(self, job_id: str, attempt_id: str, *, status: str | None = None,
                         lease_expires_at: float | None = None, checkpoint: dict | None = None,
                         error: str | None = None) -> None:
        now = time.time()
        fields, values = ["updated_at=?"], [now]
        if status is not None:
            fields.append("status=?")
            values.append(status)
        if lease_expires_at is not None:
            fields.append("lease_expires_at=?")
            values.append(float(lease_expires_at))
        if checkpoint is not None:
            fields.append("checkpoint_json=?")
            values.append(json.dumps(checkpoint, separators=(",", ":")))
        if error is not None:
            fields.append("last_error=?")
            values.append(error[:4000])
        values.extend((job_id, attempt_id))
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            cur = db.execute(f"UPDATE executions SET {','.join(fields)} WHERE job_id=? AND attempt_id=?", values)
            if cur.rowcount != 1:
                db.rollback()
                raise KeyError(f"Unknown LocalTyde execution {job_id}/{attempt_id}")
            db.commit()

    def get_execution(self, job_id: str, attempt_id: str) -> dict | None:
        with self._connect() as db:
            row = db.execute("SELECT * FROM executions WHERE job_id=? AND attempt_id=?", (job_id, attempt_id)).fetchone()
        return self._execution_dict(row) if row else None

    def active_executions(self) -> list[dict]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM executions WHERE status NOT IN "
                              "('COMPLETED','FAILED','RELEASED','CANCELLED','STALE') ORDER BY created_at").fetchall()
        return [self._execution_dict(row) for row in rows]

    @staticmethod
    def _execution_dict(row: sqlite3.Row) -> dict:
        item = dict(row)
        item["job"] = json.loads(item.pop("job_json"))
        item["checkpoint"] = json.loads(item.pop("checkpoint_json"))
        return item

    def progress_count(self, attempt_id):
        with self._connect() as db:
            return db.execute("SELECT COUNT(*) FROM stage_events WHERE attempt_id=?", (attempt_id,)).fetchone()[0]

    def log_stage(self, job_id: str, attempt_id: str, stage: str, data: dict | None = None) -> None:
        with self._connect() as db:
            db.execute("INSERT INTO stage_events(job_id,attempt_id,stage,data_json,created_at) VALUES(?,?,?,?,?)",
                       (job_id, attempt_id, stage, json.dumps(data or {}, separators=(",", ":")), time.time()))

    def enqueue_completion(self, job_id: str, attempt_id: str, lease_id: str, payload: dict) -> None:
        now = time.time()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO completion_outbox(attempt_id,job_id,lease_id,payload_json,status,created_at) "
                       "VALUES(?,?,?,?,'PENDING',?) ON CONFLICT(attempt_id) DO NOTHING",
                       (attempt_id, job_id, lease_id, json.dumps(payload, separators=(",", ":")), now))
            db.execute("UPDATE executions SET status='AWAITING_ACKNOWLEDGEMENT',updated_at=? WHERE job_id=? AND attempt_id=?",
                       (now, job_id, attempt_id))
            db.commit()

    def pending_completion(self, attempt_id: str) -> dict | None:
        with self._connect() as db:
            row = db.execute("SELECT * FROM completion_outbox WHERE attempt_id=? AND status='PENDING'", (attempt_id,)).fetchone()
        return dict(row, payload=json.loads(row["payload_json"])) if row else None

    def completion_abandoned(self, job_id: str, attempt_id: str, error: str) -> None:
        """The coordinator will never accept this completion. Keep the evidence, stop asking."""
        now = time.time()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE completion_outbox SET status='REFUSED',last_error=? WHERE attempt_id=?", (error[:4000], attempt_id))
            db.execute("UPDATE executions SET status='FAILED',last_error=?,updated_at=? WHERE job_id=? AND attempt_id=?",
                       (error[:4000], now, job_id, attempt_id))
            db.commit()

    def completion_failed(self, attempt_id: str, error: str) -> None:
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT attempts FROM completion_outbox WHERE attempt_id=?", (attempt_id,)).fetchone()
            if row:
                attempts = int(row["attempts"]) + 1
                delay = min(3600, 2 ** min(attempts, 10))
                db.execute("UPDATE completion_outbox SET attempts=?,next_attempt_at=?,last_error=? WHERE attempt_id=?",
                           (attempts, time.time() + delay, error[:4000], attempt_id))
            db.commit()

    def completion_acknowledged(self, job_id: str, attempt_id: str, ack: dict) -> None:
        now = time.time()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE completion_outbox SET status='ACKNOWLEDGED',acknowledged_at=?,last_error=NULL WHERE attempt_id=?",
                       (now, attempt_id))
            db.execute("UPDATE executions SET status='COMPLETED',updated_at=?,checkpoint_json=json_set(checkpoint_json,'$.completion_ack',json(?)) "
                       "WHERE job_id=? AND attempt_id=?", (now, json.dumps(ack), job_id, attempt_id))
            db.commit()

    def pending_completion_count(self) -> int:
        with self._connect() as db:
            return int(db.execute("SELECT count(*) FROM completion_outbox WHERE status='PENDING'").fetchone()[0])

    def failed_jobs(self, *, limit: int = 50) -> list[dict]:
        """Jobs whose newest local attempt failed. Any later attempt supersedes it."""
        with self._connect() as db:
            rows = db.execute("SELECT * FROM executions AS e WHERE status='FAILED' AND NOT EXISTS ("
                              "SELECT 1 FROM executions AS n WHERE n.job_id=e.job_id AND n.created_at>e.created_at) "
                              "ORDER BY updated_at DESC LIMIT ?", (limit,)).fetchall()
        return [self._execution_dict(row) for row in rows]

    def recent_jobs(self, *, limit: int = 100) -> list[dict]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM executions ORDER BY updated_at DESC LIMIT ?", (limit,)).fetchall()
        return [self._execution_dict(row) for row in rows]

    def attempts(self, job_id: str) -> list[dict]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM executions WHERE job_id=? ORDER BY created_at DESC LIMIT 20",
                              (job_id,)).fetchall()
            result = [self._execution_dict(row) for row in rows]
            for item in result:
                events = db.execute("SELECT stage,data_json,created_at FROM stage_events WHERE attempt_id=? "
                                    "ORDER BY id DESC LIMIT 400", (item["attempt_id"],)).fetchall()
                # Progress repeats a stage many times. Keep where each one began.
                stages = []
                for event in reversed(events):
                    if not stages or stages[-1]["stage"] != event["stage"]:
                        stages.append({"stage": event["stage"], "at": event["created_at"]})
                item["stages"] = stages
        return result

    def totals(self, since: float) -> dict:
        with self._connect() as db:
            rows = db.execute("SELECT status,count(*) AS n,"
                              "sum(CASE WHEN status='COMPLETED' THEN json_extract(checkpoint_json,'$.source_size_bytes') END) AS bytes "
                              "FROM executions WHERE updated_at>=? GROUP BY status", (since,)).fetchall()
        return {row["status"]: {"count": row["n"], "bytes": row["bytes"] or 0} for row in rows}

    def prune(self, *, events_days: int = 7, history_days: int = 90) -> None:
        """Keep a long-running worker's database small. Unacknowledged work is never removed."""
        now = time.time()
        old, older = now - events_days * 86400, now - history_days * 86400
        finished = "('COMPLETED','FAILED','RELEASED','CANCELLED','STALE')"
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM stage_events WHERE created_at<? AND attempt_id NOT IN "
                       f"(SELECT attempt_id FROM executions WHERE status NOT IN {finished})", (old,))
            db.execute("DELETE FROM completion_outbox WHERE status='ACKNOWLEDGED' AND acknowledged_at<?", (older,))
            db.execute(f"DELETE FROM executions WHERE status IN {finished} AND updated_at<? AND attempt_id NOT IN "
                       "(SELECT attempt_id FROM completion_outbox)", (older,))
            db.commit()
