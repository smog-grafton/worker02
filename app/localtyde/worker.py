from __future__ import annotations

import asyncio
import errno
import hashlib
import json
import logging
import os
import random
import re
import shutil
import time
from contextlib import asynccontextmanager
from app.localtyde.transfers import RetryBudgetExhausted, Transfer, guarded
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx

from app.localtyde import WORKER_VERSION, migration
from app.localtyde.acquisition import SourceAcquirer
from app.localtyde.hardware import capabilities, detect_hardware, memory, resources
from app.localtyde.protocol import CoordinatorClient, CoordinatorError
from app.localtyde.settings import LocalTydeSettings
from app.localtyde.state import LocalTydeState
from app.localtyde.uploader import PresignedMultipartUploader, detect_mime, sha256_file
from app.localtyde.limits import AdjustableLimiter
from app.locking import FileLock
from app.media_processing import analyze_media_for_processing, prepare_media_for_processing, validate_output
from app.media_probe import probe_media
from app.processing_profiles import normalize_processing_options, PROCESSING_MODES
from app.remote_url import RemoteUrlRetryableError

LOG = logging.getLogger("localtyde.worker")
PUBLIC_STAGES = {"CLAIMED", "DOWNLOADING", "INSPECTING", "PROCESSING", "VALIDATING", "UPLOADING",
                 "VERIFYING", "AWAITING_ACKNOWLEDGEMENT", "COMPLETED", "FAILED", "CANCELLED"}
# TeleTyde issues upload URLs only to an attempt that has reported a validated output.
GIB = 1024 ** 3
MIB = 1024 ** 2
LIMITS = {"max_active_jobs": (1, 6), "migration_slots": (0, 4), "ordinary_slots": (0, 6), "max_gpu_jobs": (0, 3),
          "max_cpu_jobs": (0, 2), "max_downloads": (1, 4), "max_uploads": (1, 4), "max_remux_jobs": (1, 4)}
VALIDATED_STAGES = {"VALIDATING", "UPLOADING", "VERIFYING", "AWAITING_ACKNOWLEDGEMENT"}


def _hash_id(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def safe_text(value) -> str | None:
    """Errors reach the monitor and the logs. Links may carry signatures, so neither shows them."""
    if not value:
        return None
    text = re.sub(r"https?://\S+", "[link]", str(value))
    return re.sub(r"(?i)\b(bearer|token|signature|password)(\s*[:=]\s*|\s+)[^\s,;]{8,}", r"\1 [hidden]", text)[:1000]


class EncodingDisabled(RuntimeError):
    """This worker cannot encode. Another executor can."""


class LocalTydeWorker:
    def __init__(self, settings: LocalTydeSettings, *, state: LocalTydeState | None = None,
                 coordinator: CoordinatorClient | None = None, mock_mode: bool = False,
                 transfer_client: httpx.AsyncClient | None = None, hardware: dict | None = None,
                 source_client=None):
        self.settings = settings
        self.state = state or LocalTydeState(settings.state_db)
        self.mock_mode = mock_mode
        self.hardware = hardware or detect_hardware(settings, smoke=True)
        self.coordinator = coordinator or CoordinatorClient(settings.coordinator_url, settings.worker_id,
                                                             settings.worker_token, display_name=settings.display_name)
        self._source_client = source_client or (lambda: None)
        self._transfer_client = transfer_client
        self._acquirer = SourceAcquirer(settings, mock_mode=mock_mode)
        self._uploader: PresignedMultipartUploader | None = None
        self._stop = asyncio.Event()
        self._fully_stopping = asyncio.Event()
        self._registered = False
        self._connected = False
        self._last_heartbeat: float | None = None
        self._connection_error: str | None = None
        self._active_tasks: dict[str, asyncio.Task] = {}
        self._cancel_events: dict[str, asyncio.Event] = {}
        self._meters = {}
        self._rejected_offers: dict[str, float] = {}
        self._disk_reservations: dict[str, int] = {}
        self._lock = FileLock(settings.home / "worker.lock")
        # A limit saved in the monitor lasts until the configuration itself changes.
        self._base_limits = self._normalize_limits({name: getattr(settings, name) for name in LIMITS})
        saved = self.state.get_setting("runtime_limits") or {}
        self.runtime_limits = (self._normalize_limits(saved["values"]) if saved.get("base") == self._base_limits
                               else dict(self._base_limits))
        self._acquirer.lanes.limit = min(2, self.runtime_limits["max_downloads"])
        self._download_sem = AdjustableLimiter(self.runtime_limits["max_downloads"])
        self._upload_sem = AdjustableLimiter(self.runtime_limits["max_uploads"])
        self._gpu_sem = AdjustableLimiter(self.runtime_limits["max_gpu_jobs"])
        self._cpu_sem = AdjustableLimiter(self.runtime_limits["max_cpu_jobs"])
        self._remux_sem = AdjustableLimiter(self.runtime_limits["max_remux_jobs"])
        self._migration_sem = AdjustableLimiter(max(1, self.runtime_limits["migration_slots"]))
        # Intake is the operator's choice and survives a restart. A coordinator
        # pause or a container stop is temporary and is never saved.
        self._load_intake()
        self._coordinator_paused = False
        self._handing_over = False
        self._grace: float | None = None
        self.phase = "starting"
        self.started_at = time.time()

    def _load_intake(self) -> None:
        self.accept_jobs = bool(self.state.get_setting("accept_jobs", self.settings.accept_jobs))
        self.draining = bool(self.state.get_setting("draining", False))

    async def run(self) -> None:
        if not self.settings.enabled:
            raise RuntimeError("LOCALTYDE_ENABLED is false")
        self.settings.prepare_directories()
        if not await self._take_over_state():
            return
        self._load_intake()
        self.phase = "running"
        for row in self.state.active_executions():
            self._disk_reservations[row["job_id"]] = self._disk_need(row["job"])
        await asyncio.to_thread(self._sweep_work_directory)
        self._uploader = PresignedMultipartUploader(self.coordinator, part_size_mb=self.settings.part_size_mb,
                                                    mock_mode=self.mock_mode, client=self._transfer_client,
                                                    lanes=self._upload_width())
        await self._recover_unfinished()
        pulse = asyncio.create_task(self._heartbeat_loop(), name="localtyde-heartbeat")
        try:
            await self._poll_loop()
        finally:
            self._stop.set()
            await self._settle()
            self._fully_stopping.set()
            pulse.cancel()
            await asyncio.gather(pulse, return_exceptions=True)
            if self._uploader:
                await self._uploader.aclose()
            await self._acquirer.aclose()
            await self.coordinator.aclose()
            self._lock.release()

    async def _take_over_state(self) -> bool:
        """Only one supervisor may use a state folder.

        During a rolling deploy the new container starts first. It stands by,
        without contacting the coordinator, until the old one lets go.
        """
        deadline = time.monotonic() + self.settings.takeover_seconds
        while not self._lock.acquire(blocking=False):
            if self._stop.is_set():
                return False
            if time.monotonic() >= deadline:
                raise RuntimeError("Another LocalTyde worker process already owns this state directory")
            if self.phase != "standby":
                self.phase = "standby"
                LOG.info("Another worker process still owns this state. Standing by for up to %ss", self.settings.takeover_seconds)
            await self._sleep_or_stop(1)
        if self._stop.is_set():
            self._lock.release()
            return False
        return True

    async def _settle(self) -> None:
        """Let running work finish within the grace period, then hand it over intact."""
        self.phase = "stopping"
        deadline = None if self._grace is None else time.monotonic() + self._grace
        while tasks := [task for task in self._active_tasks.values() if not task.done()]:
            left = None if deadline is None else deadline - time.monotonic()
            if left is not None and left <= 0 and not self._handing_over:
                LOG.info("Handing %s unfinished job(s) to the next start of this worker", len(tasks))
                self._handing_over = True
                for event in self._cancel_events.values():
                    event.set()
                deadline = time.monotonic() + 5
            elif left is not None and left <= 0:
                for task in tasks:
                    task.cancel()
                await asyncio.wait(tasks, timeout=2)
                return
            await asyncio.wait(tasks, timeout=None if deadline is None else max(.05, deadline - time.monotonic()),
                               return_when=asyncio.FIRST_COMPLETED)

    async def stop(self, *, drain: bool = True, grace: float | None = None) -> None:
        """Stop this process. The operator's intake choice is left as it was."""
        self._grace = grace
        self._stop.set()
        if not drain:
            for event in self._cancel_events.values():
                event.set()

    async def set_intake(self, action: str) -> dict:
        if action == "resume":
            await self.set_accept_jobs(True)
        elif action in {"pause", "drain"}:
            await self.set_accept_jobs(False)
            self.draining = action == "drain"
            self.state.set_setting("draining", self.draining)
        else:
            raise ValueError("Unknown intake action")
        LOG.info("Operator chose to %s", action)
        return self.intake()

    def _free_slots(self) -> dict:
        active = self.state.active_executions()
        moving = sum(migration.is_migration(row["job"]) for row in active)
        total = max(0, self.runtime_limits["max_active_jobs"] - len(active))
        migrating = self.runtime_limits["migration_slots"] if self.settings.migration_enabled else 0
        return {"active": len(active), "migrations": moving, "total": total,
                "migration": min(total, max(0, migrating - moving)),
                "ordinary": min(total, max(0, self.runtime_limits["ordinary_slots"] - (len(active) - moving)))}

    def _pressure(self) -> str | None:
        """Is there spare memory and disk for one more job right now?"""
        need = self.settings.memory_reserve_mb * MIB + migration.buffer_bytes(self.settings.part_size_mb)
        if memory()["available_bytes"] < need:
            return "memory_low"
        root = self.settings.work_dir if self.settings.work_dir.exists() else self.settings.home
        free = shutil.disk_usage(root).free - sum(self._disk_reservations.values())
        if free < self.settings.disk_reserve_mb * MIB + migration.SAMPLE_BYTES:
            return "disk_low"
        return None

    def _blocked(self) -> str | None:
        if self._stop.is_set():
            return "stopping"
        if self.phase == "standby":
            return "standby"
        if self.draining:
            return "draining"
        if not self.accept_jobs:
            return "paused"
        if self._coordinator_paused:
            return "coordinator_paused"
        return self._pressure()

    def intake(self) -> dict:
        reason = self._blocked()
        return {"open": reason is None, "reason": reason, "accept_jobs": self.accept_jobs, "draining": self.draining,
                "drained": self.draining and not self.state.active_executions()}

    async def set_accept_jobs(self, enabled: bool) -> dict:
        if enabled and not self.settings.enabled:
            raise RuntimeError("LocalTyde is disabled by configuration")
        if enabled and not self.settings.worker_token:
            raise RuntimeError("Configure LOCALTYDE_WORKER_TOKEN before enabling production job acquisition")
        if enabled and not self._connected:
            raise RuntimeError("This worker is not connected to TeleTyde yet")
        self.accept_jobs, self.draining = enabled, False
        self.state.set_setting("accept_jobs", enabled)
        self.state.set_setting("draining", False)
        return {"accept_jobs": enabled, "active_jobs": len(self._active_tasks)}

    def _failed_jobs(self) -> list[dict]:
        """Failed jobs that TeleTyde has already been told about."""
        running = {key for key, task in self._active_tasks.items() if not task.done()}
        return [row for row in self.state.failed_jobs() if row["job_id"] not in running]

    async def retry_failed(self, job_id: str | None = None) -> dict:
        """Ask TeleTyde to queue failed jobs again. Each one returns as a fresh attempt."""
        rows = [row for row in self._failed_jobs() if job_id in (None, row["job_id"])
                and not migration.is_migration(row["job"])]
        if not rows and job_id and any(row["job_id"] == job_id for row in self._failed_jobs()):
            raise RuntimeError("The Portal owns storage migrations. Retry this item there.")
        if not rows:
            raise LookupError("No failed job to retry")
        if not self._connected:
            raise RuntimeError("This worker is not connected to TeleTyde yet")
        results = []
        for row in rows:
            result = {"job_id": row["job_id"], "requeued": False}
            try:
                await self.coordinator.requeue(row["job_id"])
                result["requeued"] = True
                self._rejected_offers.pop(row["job_id"], None)
                self.state.update_execution(row["job_id"], row["attempt_id"], status="RELEASED")
            except CoordinatorError as exc:
                result["message"] = str(exc)
                if exc.status_code == 409:
                    # TeleTyde already finished, requeued or removed it, so stop listing it.
                    self.state.update_execution(row["job_id"], row["attempt_id"], status="STALE")
            LOG.info("Retry requested for %s: %s", row["job_id"], "requeued" if result["requeued"] else result["message"])
            results.append(result)
        return {"results": results, "requeued": sum(row["requeued"] for row in results), "accept_jobs": self.accept_jobs}

    def _upload_width(self):
        if self.settings.transfer_mode in {"single", "original"}:
            return 1
        return min(self.runtime_limits["max_uploads"], self.settings.upload_lanes)

    async def set_limits(self, values: dict) -> dict:
        if not isinstance(values, dict) or set(values) - set(LIMITS):
            raise ValueError("Concurrency update contains unknown limits")
        candidate = self._normalize_limits({**self.runtime_limits, **values})
        self.runtime_limits = candidate
        await self._gpu_sem.set_limit(candidate["max_gpu_jobs"])
        await self._cpu_sem.set_limit(candidate["max_cpu_jobs"])
        await self._download_sem.set_limit(candidate["max_downloads"])
        await self._upload_sem.set_limit(candidate["max_uploads"])
        await self._remux_sem.set_limit(candidate["max_remux_jobs"])
        await self._migration_sem.set_limit(max(1, candidate["migration_slots"]))
        await self._acquirer.lanes.set_limit(min(2, candidate["max_downloads"]))
        if self._uploader:
            await self._uploader.lanes.set_limit(self._upload_width())
        self.state.set_setting("runtime_limits", {"base": self._base_limits, "values": candidate})
        return candidate

    @staticmethod
    def _normalize_limits(values: dict) -> dict:
        result = {}
        for name, (low, high) in LIMITS.items():
            value = int(values.get(name, low))
            if not low <= value <= high:
                raise ValueError(f"{name} must be between {low} and {high} on this worker")
            result[name] = value
        return result

    async def _heartbeat_loop(self) -> None:
        backoff, prune_at = 1.0, 0.0
        while not self._fully_stopping.is_set():
            if time.monotonic() >= prune_at:
                prune_at = time.monotonic() + 6 * 3600
                await asyncio.to_thread(self.state.prune)
            if not self.settings.worker_token:
                self._connected = False
                self._connection_error = "LOCALTYDE_WORKER_TOKEN is not configured"
                await self._sleep_or_event(min(10, self.settings.heartbeat_seconds), self._fully_stopping)
                continue
            try:
                data = await asyncio.to_thread(self._capabilities)
                if not self._registered:
                    await self.coordinator.register(data)
                    self._registered = True
                active = self.state.active_executions()
                response = await self.coordinator.heartbeat(
                    data,
                    [{"job_id": row["job_id"], "attempt_id": row["attempt_id"], "lease_id": row["lease_id"],
                      "status": row["status"]} for row in active])
                self._connected = True
                self._last_heartbeat = time.time()
                self._connection_error = None
                backoff = 1.0
                paused = False
                for command in response.get("commands", []):
                    kind = command.get("command") or command.get("type")
                    if kind in {"CANCEL", "CANCEL_JOB"}:
                        await self._cancelled_by_coordinator(str(command.get("job_id")))
                    elif kind in {"PAUSE", "PAUSE_ACQUISITION"}:
                        paused = True
                if paused != self._coordinator_paused:
                    LOG.info("The coordinator %s new work", "paused" if paused else "resumed")
                self._coordinator_paused = paused
                await self._sleep_or_event(self.settings.heartbeat_seconds, self._fully_stopping)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._connected = False
                self._registered = False
                self._connection_error = str(exc)
                LOG.warning("Coordinator heartbeat failed (%s); retrying in %.1fs", type(exc).__name__, backoff)
                await self._sleep_or_event(backoff + random.uniform(0, min(1, backoff / 4)), self._fully_stopping)
                backoff = min(60, backoff * 2)

    async def _cancelled_by_coordinator(self, job_id: str) -> None:
        """A heartbeat no longer recognises this attempt.

        An attempt that already submitted its completion is waiting for the
        coordinator to verify storage, so only its receipt decides the outcome.
        """
        row = next((row for row in self.state.active_executions() if row["job_id"] == job_id), None)
        if row and not row["checkpoint"].get("completion_payload") and (event := self._cancel_events.get(job_id)):
            event.set()

    async def _poll_loop(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            finished = [(key, task) for key, task in self._active_tasks.items() if task.done()]
            for key, task in finished:
                if self._active_tasks.get(key) is task:
                    self._active_tasks.pop(key, None)
                    self._disk_reservations.pop(key, None)
                    self._cancel_events.pop(key, None)
            if not self.settings.worker_token or not self._connected:
                await self._sleep_or_stop(max(self.settings.poll_interval_seconds, backoff))
                backoff = min(30, backoff * 2)
                continue
            await self._recover_unfinished()
            slots = self._free_slots()
            if not (slots["ordinary"] or slots["migration"]) or await asyncio.to_thread(self._blocked):
                await self._sleep_or_stop(self.settings.poll_interval_seconds)
                continue
            try:
                await self._take_work(slots)
                backoff = 1.0
            except Exception as exc:
                if not isinstance(exc, CoordinatorError) or exc.status_code not in {409, 422}:
                    self._connection_error = str(exc)
                    backoff = min(30, backoff * 2)
            delay = self.settings.poll_interval_seconds if backoff <= 1 else max(
                self.settings.poll_interval_seconds, backoff + random.uniform(0, backoff / 5))
            await self._sleep_or_stop(delay)

    async def _take_work(self, slots: dict) -> None:
        caps = await asyncio.to_thread(self._capabilities)
        split = ({"ordinary_slots": slots["ordinary"], "migration_slots": slots["migration"]}
                 if self.settings.migration_enabled else {})
        wanted = min(slots["total"], slots["ordinary"] + slots["migration"])
        offers = await self.coordinator.offer(caps, wanted, excluded_job_ids=self._rejected_ids(), **split)
        for offer in offers:
            kind = "migration" if migration.is_migration(offer) else "ordinary"
            if not self._free_slots()[kind] or self._stop.is_set():
                continue
            try:
                self._validate_offer(offer)
            except Exception as exc:
                job_id = str(offer.get("job_id") or "")
                if job_id:
                    self._rejected_offers[job_id] = time.time() + 900
                LOG.info("Skipped unsupported offer %s: %s", job_id, exc)
                continue
            try:
                job = await self.coordinator.claim(offer)
            except CoordinatorError as exc:
                if exc.status_code not in {409, 422}:
                    raise
                LOG.info("Offer for %s is gone (%s)", offer.get("job_id"), exc.code)
                continue
            try:
                self.state.record_claim(job, self.settings.worker_id)
            except Exception:
                # Without durable local ownership, give the claim back immediately.
                await self.coordinator.release(job["job_id"], self._identity_payload(job, reason="LOCAL_STATE_REJECTED"))
                raise
            job_id = str(job["job_id"])
            self._disk_reservations[job_id] = self._disk_need(job)
            self._active_tasks[job_id] = asyncio.create_task(self._execute(job), name=f"localtyde-{job_id}")

    def _disk_need(self, job: dict) -> int:
        """Worst-case temporary bytes for this job on this worker."""
        if migration.streams(job):
            return migration.SAMPLE_BYTES
        size = int((job.get("source") or {}).get("size_bytes") or job.get("source_size_bytes")
                   or (job.get("limits") or {}).get("max_source_bytes") or 0)
        original = (job.get("processing") or {}).get("mode") == "direct_transfer"
        return size + 64 * MIB if original and size else max(GIB, size * 2)

    def _sweep_work_directory(self) -> None:
        """Remove temporary folders of attempts that ended while the worker was down."""
        root = self.settings.work_dir
        keep = {_hash_id(row["job_id"]) for row in self.state.active_executions()}
        for folder in root.iterdir():
            if re.fullmatch(r"[0-9a-f]{64}", folder.name) and folder.name not in keep and not folder.is_symlink():
                shutil.rmtree(folder, ignore_errors=True)

    def _validate_offer(self, offer: dict) -> None:
        if offer.get("protocol_version") != 1 or offer.get("processing_contract_version", 1) != 1:
            raise ValueError("unsupported worker or processing contract version")
        processing = normalize_processing_options(offer.get("processing"))
        if processing.get("mode") not in PROCESSING_MODES:
            raise ValueError("unsupported processing mode")
        restrictions = offer.get("creator_processing_restrictions") or {}
        requirements = offer.get("execution_requirements") or {}
        for restriction in (restrictions, requirements):
            allowed_modes = restriction.get("allowed_processing_modes") or restriction.get("processing_modes")
            if allowed_modes and processing.get("mode") not in allowed_modes:
                raise ValueError("offered processing mode is outside the creator's permitted modes")
        source_type = offer.get("source_type")
        if source_type not in {"remote_url", "telegram", "local_file" if self.mock_mode else ""}:
            raise ValueError("unsupported source acquisition type")
        if migration.is_migration(offer) and not (self.settings.migration_enabled and source_type == "remote_url"
                                                  and processing.get("mode") == "direct_transfer"):
            raise ValueError("storage migration only copies original files from a remote URL")
        # TeleTyde relays Telegram files itself. Only the "original" transfer
        # mode needs a Telegram session on this machine.
        if source_type == "telegram" and self.settings.transfer_mode == "original":
            if not self.settings.tg_api_id or not self.settings.tg_api_hash:
                raise ValueError("Telegram API credentials are incomplete; configure TG_API_ID and TG_API_HASH")
            if not self.settings.telegram_session_authorized:
                raise ValueError("LocalTyde's private Telegram session is not authorized; no Telegram offer was claimed")
        size = int(offer.get("source_size_bytes") or 0)
        limit = self._source_limit(offer)
        if size and size > limit:
            raise ValueError("offered source exceeds the most restrictive worker, coordinator, or creator size limit")
        minimum_ram = int(requirements.get("minimum_ram_bytes") or 0)
        if minimum_ram and memory()["available_bytes"] < minimum_ram:
            raise ValueError("insufficient currently available RAM")
        if (restrictions.get("requires_nvenc") or requirements.get("requires_nvenc")) and not self.hardware.get("nvenc", {}).get("available"):
            raise ValueError("offer explicitly requires NVENC, which is unavailable")
        encoder = str(requirements.get("required_encoder") or requirements.get("video_encoder")
                      or restrictions.get("video_encoder") or "").lower()
        if encoder not in {"", "auto", "software", "libx264", "nvenc", "h264_nvenc"}:
            raise ValueError("unsupported explicit video encoder requirement")
        storage = offer.get("storage_target")
        if not isinstance(storage, str) or not storage.strip():
            raise ValueError("offer omitted its coordinator-selected storage target")
        available = shutil.disk_usage(self.settings.work_dir if self.settings.work_dir.exists() else self.settings.home).free
        if available - sum(self._disk_reservations.values()) < self.settings.disk_reserve_mb * MIB + self._disk_need(offer):
            raise ValueError("insufficient disk space after the configured reserve")

    def _source_limit(self, job: dict) -> int:
        candidates = [int(self.settings.max_source_bytes)]
        containers = [job.get("limits") or {}, job.get("creator_processing_restrictions") or {},
                      job.get("execution_requirements") or {}]
        byte_keys = ("max_source_bytes", "maximum_source_bytes", "max_source_size_bytes", "maximum_source_size_bytes")
        mb_keys = ("max_source_size_mb", "maximum_source_size_mb")
        for container in containers:
            for key in byte_keys:
                value = container.get(key)
                if value is not None and int(value) > 0:
                    candidates.append(int(value))
            for key in mb_keys:
                value = container.get(key)
                if value is not None and float(value) > 0:
                    candidates.append(int(float(value) * 1024 * 1024))
        return min(candidates)

    def _rejected_ids(self) -> list[str]:
        now = time.time()
        self._rejected_offers = {key: expiry for key, expiry in self._rejected_offers.items() if expiry > now}
        return list(self._rejected_offers)

    def _capabilities(self) -> dict:
        active = self.state.active_executions()
        result = capabilities(self.settings, self.hardware, active)
        slots, reason = self._free_slots(), self._blocked()
        result["limits"] = {**self.runtime_limits, "max_source_bytes": self.settings.max_source_bytes}
        result["available_slots"] = 0 if reason else slots["total"]
        result["supported_source_types"] = ["remote_url", "telegram"]
        # Without an encoder this worker only delivers original bytes.
        encodes = self.runtime_limits["max_cpu_jobs"] or self.hardware.get("nvenc", {}).get("available")
        result["supported_processing_modes"] = sorted(PROCESSING_MODES) if encodes else ["direct_transfer"]
        result["storage_migration"] = {
            "enabled": self.settings.migration_enabled, "accepting": reason is None, "reason": reason or "ready",
            "max_transfers": self.runtime_limits["migration_slots"], "streaming": True}
        return result

    async def _recover_unfinished(self) -> None:
        if not self.settings.worker_token or not self._connected:
            return
        for row in self.state.active_executions():
            if row["job_id"] in self._active_tasks:
                continue
            if row["checkpoint"].get("completion_payload"):
                # The upload is finished. Collect its receipt whatever the lease says.
                self._active_tasks[row["job_id"]] = asyncio.create_task(
                    self._execute(row["job"]), name=f"localtyde-receipt-{row['job_id']}")
                continue
            try:
                status = await self.coordinator.status(row["job_id"], attempt_id=row["attempt_id"], lease_id=row["lease_id"])
            except CoordinatorError as exc:
                if exc.status_code == 409 and exc.code == "STALE_LEASE":
                    self.state.update_execution(row["job_id"], row["attempt_id"], status="STALE")
                    self._cleanup_attempt(row["job_id"], row["attempt_id"])
                    self._disk_reservations.pop(row["job_id"], None)
                continue
            except Exception as exc:
                # Network loss is not proof of lease loss. Keep files and
                # checkpoints intact, then reconcile again on the next loop.
                LOG.info("Reconciliation pending for %s: %s", row["job_id"], type(exc).__name__)
                continue
            if status.get("cancel_requested") or status.get("status") in {"CANCELLED", "FAILED", "COMPLETED"}:
                if status.get("status") == "COMPLETED":
                    self.state.update_execution(row["job_id"], row["attempt_id"], status="COMPLETED")
                elif status.get("cancel_requested") or status.get("status") == "CANCELLED":
                    self.state.update_execution(row["job_id"], row["attempt_id"], status="CANCELLED")
                else:
                    self.state.update_execution(row["job_id"], row["attempt_id"], status="STALE")
                self._cleanup_attempt(row["job_id"], row["attempt_id"])
                continue
            if float(status.get("lease_expires_at") or 0) <= time.time():
                self.state.update_execution(row["job_id"], row["attempt_id"], status="STALE",
                                            error="Lease expired before restart; coordinator reconciliation required")
                self._cleanup_attempt(row["job_id"], row["attempt_id"])
                continue
            row["job"]["lease_expires_at"] = float(status["lease_expires_at"])
            task = asyncio.create_task(self._execute(row["job"]), name=f"localtyde-recover-{row['job_id']}")
            self._active_tasks[row["job_id"]] = task

    async def _execute(self, job: dict) -> None:
        job_id, attempt_id = str(job["job_id"]), str(job["attempt_id"])
        event = self._cancel_events.setdefault(job_id, asyncio.Event())
        execution = self.state.get_execution(job_id, attempt_id)
        if not execution:
            return
        job["checkpoint"] = execution["checkpoint"]
        job["lease_expires_at"] = max(float(job["lease_expires_at"]), float(execution["lease_expires_at"]))
        lease_task = asyncio.create_task(self._lease_loop(job, event), name=f"lease-{job_id}")
        started = time.monotonic()
        job["checkpoint"].setdefault("progress_sequence", self.state.progress_count(attempt_id))
        timings = job["checkpoint"].get("timings", {})
        try:
            if event.is_set():
                raise asyncio.CancelledError()
            if job["checkpoint"].get("completion_payload"):
                self.state.enqueue_completion(job_id, attempt_id, job["lease_id"], job["checkpoint"]["completion_payload"])
                self._cleanup_attempt(job_id, attempt_id)
                await self._await_receipt(job_id, attempt_id)
                return
            directory = self.settings.work_dir / _hash_id(job_id) / _hash_id(attempt_id)
            directory.mkdir(parents=True, exist_ok=True)
            source_path = directory / "source.media"
            checkpoint = job["checkpoint"]
            if migration.streams(job):
                await self._stream_original(job, directory, timings, event)
                source_info = checkpoint["source_info"]
            elif not await asyncio.to_thread(self._validated_file_checkpoint, source_path, checkpoint, "source"):
                async with self._transfer(job, "DOWNLOADING", self._download_sem, event) as meter:
                    async def dl_progress(current, total):
                        meter.update(current, total)
                    source_info = await self._acquirer.download(job, source_path, dl_progress, event.is_set,
                                                                self._source_limit(job), report=meter)
                timings["download_seconds"] = meter.snapshot()["elapsed_seconds"]
                hash_start = time.monotonic()
                source_hash = await asyncio.to_thread(sha256_file, source_path, event.is_set)
                timings["source_hash_seconds"] = round(time.monotonic()-hash_start, 3)
                if job["source"].get("sha256") and source_hash != job["source"]["sha256"].lower():
                    raise ValueError("Source SHA-256 did not match the assignment")
                checkpoint.update(source_path=str(source_path), source_sha256=source_hash,
                                  source_size_bytes=source_path.stat().st_size, source_info=source_info,
                                  timings=timings)
                self.state.update_execution(job_id, attempt_id, status="DOWNLOADING", checkpoint=checkpoint)
            else:
                source_info = checkpoint["source_info"]

            if event.is_set():
                raise asyncio.CancelledError()
            options = normalize_processing_options(job.get("processing"))
            # After a failed upload, resend the output that already passed. Encoding it
            # again would waste the work and change the bytes TeleTyde authorized.
            if not checkpoint.get("upload_result") and not await self._output_ready(directory, checkpoint):
                checkpoint.pop("output_validated", None)
                if options["mode"] == "direct_transfer":
                    self._prepare_original(job, source_path, source_info, timings)
                    if migration.is_migration(job):
                        await self._inspect_original(job, source_path)
                else:
                    await self._process_media(job, directory, source_path, source_info, options, timings, event)
                self.state.update_execution(job_id, attempt_id, status="VALIDATING", checkpoint=checkpoint)

            if checkpoint.get("upload_result"):
                uploaded = checkpoint["upload_result"]
            else:
                if event.is_set():
                    raise asyncio.CancelledError()
                await self._set_stage(job, "VALIDATING", 100, {}, required=True)
                async with self._transfer(job, "UPLOADING", self._upload_sem, event) as meter:
                    async def part_checkpoint(part_state: dict):
                        checkpoint.update(part_state)
                        self.state.update_execution(job_id, attempt_id, checkpoint=checkpoint)

                    async def upload_progress(current, total):
                        meter.acked = current

                    uploaded = await self._uploader.upload(job=job, path=Path(checkpoint["output_path"]),
                                                           filename=checkpoint["output_filename"],
                                                           mime_type=checkpoint["output_mime_type"],
                                                           sha256=checkpoint["output_sha256"],
                                                           completed_parts=checkpoint.get("completed_parts"),
                                                           checkpoint=part_checkpoint, progress=upload_progress,
                                                           cancelled=event.is_set, report=meter)
                timings["upload_seconds"] = meter.snapshot()["elapsed_seconds"]
                checkpoint["upload_result"] = uploaded
                checkpoint["timings"] = timings
                self.state.update_execution(job_id, attempt_id, status="VERIFYING", checkpoint=checkpoint)

            await self._set_stage(job, "VERIFYING", 0, {"storage_target": uploaded["storage_target"]})
            processing_result = checkpoint["processing_result"]
            completion = {"job_id": job_id, "portal_source_id": job.get("portal_source_id"),
                          "worker_id": self.settings.worker_id, "attempt_id": attempt_id, "lease_id": job["lease_id"],
                          "storage_target": uploaded["storage_target"], "object_key": uploaded["object_key"],
                          "upload_id": uploaded["upload_id"], "parts": uploaded["parts"],
                          "file_size_bytes": uploaded["size_bytes"], "mime_type": uploaded["mime_type"],
                          "sha256": uploaded["sha256"], "output_filename": uploaded["filename"],
                          "source_metadata": checkpoint["source_metadata"], "output_metadata": checkpoint["output_metadata"],
                          "processing_instructions": options, "processing_result": processing_result,
                          "processing_method": processing_result.get("method"),
                          "encoder_used": processing_result.get("encoder_used"),
                          "selected_audio_stream_index": processing_result.get("selected_audio_stream_index"),
                          "durations": {**timings, "total_seconds": round(time.monotonic() - started, 3)},
                          "compression_savings_bytes": int(checkpoint["source_size_bytes"]) - int(uploaded["size_bytes"]),
                          "completed_at": datetime.now(timezone.utc).isoformat()}
            checkpoint["completion_payload"] = completion
            await self._set_stage(job, "AWAITING_ACKNOWLEDGEMENT", 100, {})
            self.state.enqueue_completion(job_id, attempt_id, job["lease_id"], completion)
            self._cleanup_attempt(job_id, attempt_id)
            await self._await_receipt(job_id, attempt_id)
        except asyncio.CancelledError:
            if self._handing_over:
                LOG.info("Job %s is kept for the next start of this worker", job_id)
                raise
            self._cleanup_attempt(job_id, attempt_id)
            current = self.state.get_execution(job_id, attempt_id)
            if current and current["status"] == "STALE":
                raise  # Another attempt owns the job now. There is nothing left to release.
            self.state.update_execution(job_id, attempt_id, status="CANCELLED", error="The coordinator cancelled this job")
            try:
                await self.coordinator.release(job_id, self._identity_payload(job, reason="WORKER_CANCELLED"))
            except Exception:
                LOG.info("Unable to release cancelled claim %s; lease expiry will recover it", job_id)
            raise
        except Exception as exc:
            if self._handing_over:
                return
            if isinstance(exc, CoordinatorError) and exc.code == "STALE_LEASE":
                self.state.update_execution(job_id, attempt_id, status="STALE", error=str(exc))
                event.set()
            if event.is_set():
                current = self.state.get_execution(job_id, attempt_id)
                terminal = "STALE" if current and current["status"] == "STALE" else "CANCELLED"
                self.state.update_execution(job_id, attempt_id, status=terminal, error=str(exc))
                self._cleanup_attempt(job_id, attempt_id)
                try:
                    await self.coordinator.release(job_id, self._identity_payload(job, reason="CANCELLED_OR_STALE"))
                except Exception:
                    pass
                return
            retryable = self._is_retryable(exc)
            # A download that used up its own retries has nothing worth keeping here.
            # Hand it back to TeleTyde's queue instead of holding a slot for longer.
            checkpoint = job["checkpoint"]
            exhausted = isinstance(exc, RetryBudgetExhausted) and not checkpoint.get("source_sha256")
            if retryable and not exhausted and int(checkpoint.get("retry_count", 0)) < 4:
                delay = min(60, 2 ** min(int(checkpoint.get("retry_count") or 0) + 1, 6))
                checkpoint["retry_count"] = int(checkpoint.get("retry_count") or 0) + 1
                self.state.update_execution(job_id, attempt_id, status="RETRYING", checkpoint=checkpoint,
                                            error=f"Transient failure: {exc}")
                retry = asyncio.create_task(self._retry_execution(job, lease_task, event, delay),
                                            name=f"localtyde-retry-{job_id}")
                self._active_tasks[job_id] = retry
                lease_task = None
                LOG.warning("Transient job error; retrying %s in %ss: %s", job_id, delay, type(exc).__name__)
                return
            LOG.error("LocalTyde job %s failed (%s: %s)", job_id, type(exc).__name__, (safe_text(exc) or "")[:300])
            try:
                await self._set_stage(job, "FAILED", 0, {"error": safe_text(exc) or type(exc).__name__})
            except Exception:
                pass
            self.state.update_execution(job_id, attempt_id, status="FAILED", error=str(exc))
            try:
                response = await self.coordinator.fail(job_id, {
                    **self._identity_payload(job), "error_code": type(exc).__name__,
                    "message": safe_text(exc) or type(exc).__name__, "retryable": retryable})
                if response.get("requeued"):
                    self.state.update_execution(job_id, attempt_id, status="RELEASED")
                    LOG.info("TeleTyde requeued job %s after a transient failure", job_id)
            except Exception:
                LOG.warning("Could not report job failure to coordinator; local failure is durable")
            self._cleanup_attempt(job_id, attempt_id)
        finally:
            if lease_task is not None:
                lease_task.cancel()
                await asyncio.gather(lease_task, return_exceptions=True)
            if job_id not in self._active_tasks or self._active_tasks.get(job_id) is asyncio.current_task():
                self._cancel_events.pop(job_id, None)

    async def _output_ready(self, directory: Path, checkpoint: dict) -> bool:
        output = Path(checkpoint.get("output_path") or "")
        return bool(checkpoint.get("output_validated") and output.parent == directory.resolve()
                    and await asyncio.to_thread(self._validated_file_checkpoint, output, checkpoint, "output"))

    async def _stream_original(self, job: dict, directory: Path, timings: dict, event: asyncio.Event) -> None:
        """Migrate in one pass. Only a small index sample ever touches this disk."""
        checkpoint, source = job["checkpoint"], job["source"]
        if checkpoint.get("upload_result"):
            return
        job_id, attempt_id = str(job["job_id"]), str(job["attempt_id"])

        async def save(_state):
            self.state.update_execution(job_id, attempt_id, checkpoint=checkpoint)

        def live():
            return not event.is_set() and time.time() < float(job["lease_expires_at"])

        checkpoint["source_info"] = {"file_name": source["file_name"]}
        async with self._transfer(job, "UPLOADING", self._migration_sem, event) as meter:
            result = await guarded(migration.StreamTransfer(
                job=job, coordinator=self.coordinator, http=self._uploader.client, meter=meter, live=live,
                checkpoint=save, sample=directory / "sample.mp4", ffprobe=self.settings.ffprobe_binary,
                part_bytes=self.settings.part_size_mb * MIB, mock_mode=self.mock_mode,
                source_client=self._source_client()).run(), live)
        size = int(source["size_bytes"])
        elapsed = meter.snapshot()["elapsed_seconds"]
        timings.update(download_seconds=elapsed, upload_seconds=elapsed, processing_seconds=0.0)
        checkpoint.update(
            source_sha256=result["sha256"], source_size_bytes=size, upload_result=result["upload"], output_validated=True,
            source_metadata={"origin_content_type": source.get("mime_type"), "origin_size": size, "size_bytes": size,
                             "etag": result["etag"], "last_modified": result["last_modified"]},
            output_metadata={**result["media"], "size_bytes": size}, timings=timings, encoder_used=None,
            processing_result=self._original_result(size, "streamed"))
        self.state.update_execution(job_id, attempt_id, status="VALIDATING", checkpoint=checkpoint)
        await self._set_stage(job, "VALIDATING", 100, {}, required=True)

    async def _inspect_original(self, job: dict, source_path: Path) -> None:
        checkpoint = job["checkpoint"]
        await self._set_stage(job, "INSPECTING", 0, {})
        checkpoint.pop("output_validated", None)
        media = await asyncio.to_thread(migration.inspect_file, self.settings.ffprobe_binary, source_path,
                                        migration.is_strict(job.get("metadata")))
        checkpoint["output_metadata"].update(media)
        checkpoint.update(output_validated=True, output_mime_type=job["source"]["mime_type"],
                          output_filename=job["source"]["file_name"],
                          processing_result=self._original_result(int(checkpoint["source_size_bytes"]), "staged"))

    @staticmethod
    def _original_result(size: int, delivery_path: str | None = None) -> dict:
        result = {"method": "direct_transfer", "profile": "direct_transfer", "source_size": size,
                  "output_size": size, "bytes_saved": 0, "percentage_saved": 0, "duration_seconds": 0,
                  "video_copied": True, "audio_copied": True, "encoder_used": None,
                  "reason": "Original bytes delivered without media processing.",
                  "validation": {"passed": True, "source_size_verified": True}}
        if delivery_path:
            result["delivery_path"] = delivery_path
            result["validation"]["layout"] = "complete_mp4"
        return result

    def _prepare_original(self, job: dict, source_path: Path, source_info: dict, timings: dict) -> None:
        """Direct transfer delivers the exact source bytes, so FFmpeg never sees them."""
        checkpoint = job["checkpoint"]
        size = int(checkpoint["source_size_bytes"])
        declared = int(job["source"].get("size_bytes") or size)
        if size != declared:
            raise ValueError(f"Source is {size} bytes but TeleTyde assigned {declared}; the original has changed")
        filename = Path(source_info.get("file_name") or job["source"].get("file_name") or "video.bin").name
        mime_type = str(source_info.get("mime_type") or "").lower()
        if not re.fullmatch(r"video/[a-z0-9.+-]+|application/mp4", mime_type):
            guessed = detect_mime(Path(filename))
            mime_type = guessed if guessed.startswith("video/") else "application/octet-stream"
        timings["processing_seconds"] = 0.0
        checkpoint.update(
            output_validated=True, output_path=str(source_path.resolve()), output_sha256=checkpoint["source_sha256"],
            output_size_bytes=size, output_filename=filename, output_mime_type=mime_type,
            source_metadata={"origin_content_type": source_info.get("mime_type"), "origin_size": size, "size_bytes": size},
            output_metadata={"size_bytes": size},
            processing_result=self._original_result(size),
            timings=timings, encoder_used=None)

    async def _process_media(self, job: dict, directory: Path, source_path: Path, source_info: dict,
                             options: dict, timings: dict, event: asyncio.Event) -> None:
        job_id, checkpoint = str(job["job_id"]), job["checkpoint"]
        await self._set_stage(job, "INSPECTING", 0, {})
        engine = self._engine_settings(encoder="cpu")
        loop = asyncio.get_running_loop()

        def media_progress(stage: str, data: dict):
            data = dict(data or {})
            percent = float(data.pop("progress_pct", 0) or 0)
            public_stage = "VALIDATING" if stage == "validating" else "INSPECTING" if stage == "inspecting" else "PROCESSING"
            future = asyncio.run_coroutine_threadsafe(self._set_stage(job, public_stage, percent, data), loop)
            future.result(timeout=60)

        inspect_started = time.monotonic()
        analysis = await asyncio.to_thread(analyze_media_for_processing, engine, source_path, options,
                                           media_progress, event.is_set)
        if event.is_set():
            raise asyncio.CancelledError()
        timings["inspect_seconds"] = round(time.monotonic()-inspect_started, 3)
        source_probe = analysis.source_probe
        if source_probe.size_bytes > self._source_limit(job):
            raise ValueError("Downloaded media exceeds the most restrictive worker, coordinator, or creator source-size limit")
        if options["mode"] == "keep_original" and (source_probe.probe_warnings or not source_probe.timestamps_valid):
            raise ValueError("Keep Original contract rejected media with invalid sampled timestamps")

        chosen_encoder, encoder_reason, requires_software = self._choose_encoder(job, analysis)
        processing_started = time.monotonic()
        await self._set_stage(job, "PROCESSING", 0, {"encoder": chosen_encoder, "selection_reason": encoder_reason})
        if analysis.decision.encodes_video and chosen_encoder == "nvenc":
            semaphore = self._gpu_sem
        elif analysis.decision.encodes_video:
            semaphore = self._cpu_sem
        else:
            semaphore = self._remux_sem
        if not semaphore.limit:
            raise EncodingDisabled("Video encoding is turned off on this worker")
        try:
            async with semaphore.slot():
                engine = self._engine_settings(encoder=chosen_encoder)
                prepared = await asyncio.to_thread(prepare_media_for_processing, engine, source_path,
                                                   options, analysis, media_progress, event.is_set,
                                                   None, True)
        except (Exception, asyncio.CancelledError) as exc:
            failure_text = str(exc).lower()
            non_resource_failure = not any(term in failure_text for term in
                                           ("disk space", "no space left", "safety reserve", "timed out", "timeout"))
            can_fallback = (chosen_encoder == "nvenc" and self.settings.allow_cpu_fallback and
                            not requires_software and not event.is_set() and
                            not isinstance(exc, (asyncio.CancelledError, TimeoutError)) and non_resource_failure)
            if not can_fallback:
                raise
            fallback_reason = f"NVENC failed ({type(exc).__name__}: {str(exc)[:300]}); CPU fallback was permitted."
            LOG.warning("%s; retrying job %s with CPU x264", fallback_reason, job_id)
            chosen_encoder = "cpu"
            await self._set_stage(job, "PROCESSING", 0, {"encoder": "cpu", "fallback_reason": fallback_reason})
            async with self._cpu_sem.slot():
                engine = self._engine_settings(encoder="cpu")
                prepared = await asyncio.to_thread(prepare_media_for_processing, engine, source_path,
                                                   options, analysis, media_progress, event.is_set,
                                                   None, True)
        timings["processing_seconds"] = round(time.monotonic() - processing_started, 3)
        output_path = Path(prepared.delivery_path).resolve()
        if output_path.parent != directory.resolve() or output_path.is_symlink() or not output_path.is_file():
            raise RuntimeError("Media engine returned an unsafe or incomplete output file")
        await self._set_stage(job, "VALIDATING", 98, {})
        validation_started = time.monotonic()
        # Re-probe persisted outputs before checkpointing or uploading.
        output_probe = await asyncio.to_thread(probe_media, engine.ffprobe_binary, output_path)
        validate_output(source_probe, output_probe, prepared.processing, prepared.decision)
        timings["validation_seconds"] = round(time.monotonic()-validation_started, 3)
        hash_start = time.monotonic()
        digest = (checkpoint["source_sha256"] if output_path == source_path.resolve()
                  else await asyncio.to_thread(sha256_file, output_path, event.is_set))
        timings["output_hash_seconds"] = round(time.monotonic()-hash_start, 3)
        output_formats = (output_probe.container_format or "").split(",")
        if output_probe.is_mp4:
            output_suffix, mime_type = ".mp4", "video/mp4"
        elif "matroska" in output_formats:
            output_suffix, mime_type = ".mkv", "video/x-matroska"
        elif "webm" in output_formats:
            output_suffix, mime_type = ".webm", "video/webm"
        elif "mov" in output_formats:
            output_suffix, mime_type = ".mov", "video/quicktime"
        else:
            output_suffix, mime_type = Path(source_info.get("file_name") or "video.bin").suffix or ".bin", "application/octet-stream"
        original_name = source_info.get("file_name") or str((job.get("metadata") or {}).get("file_name") or "video")
        filename = Path(original_name).with_suffix(output_suffix).name
        result_metadata = prepared.metadata()
        result_metadata["encoder_used"] = (chosen_encoder if analysis.decision.encodes_video else
                                            "stream_copy" if not analysis.decision.encodes_audio else "ffmpeg_audio")
        result_metadata["encoder_selection_reason"] = encoder_reason
        checkpoint.update(output_validated=True, output_path=str(output_path), output_sha256=digest,
                          output_size_bytes=output_path.stat().st_size, output_filename=filename,
                          output_mime_type=mime_type, output_metadata=output_probe.metadata(),
                          source_metadata=source_probe.metadata(), processing_result=result_metadata,
                          timings=timings, encoder_used=result_metadata["encoder_used"])

    @staticmethod
    def _is_retryable(exc: Exception) -> bool:
        if isinstance(exc, RemoteUrlRetryableError):
            return True
        if isinstance(exc, CoordinatorError):
            return exc.status_code is None or exc.status_code in {408, 425, 429, 500, 502, 503, 504}
        if isinstance(exc, OSError) and (exc.errno == errno.ENOSPC or "reserve" in str(exc).lower()):
            return True  # This disk is full, not the job's fault.
        return isinstance(exc, (EncodingDisabled, RetryBudgetExhausted, httpx.TransportError, TimeoutError, ConnectionError))

    async def _retry_execution(self, job: dict, lease_task: asyncio.Task,
                               cancelled: asyncio.Event, delay: float) -> None:
        await self._sleep_or_event(delay, cancelled)
        if cancelled.is_set() or self._fully_stopping.is_set():
            lease_task.cancel()
            await asyncio.gather(lease_task, return_exceptions=True)
            return
        lease_task.cancel()
        await asyncio.gather(lease_task, return_exceptions=True)
        retry = asyncio.create_task(self._execute(job), name=f"localtyde-retry-{job['job_id']}")
        self._active_tasks[str(job["job_id"])] = retry
        await retry

    def _choose_encoder(self, job: dict, analysis) -> tuple[str, str, bool]:
        if not analysis.decision.encodes_video:
            return "cpu", "No video encode required by the inherited processing decision", False
        requirements = job.get("creator_processing_restrictions") or {}
        requirements = {**requirements, **(job.get("execution_requirements") or {})}
        explicit = str(requirements.get("video_encoder") or "").lower()
        explicit = str(requirements.get("required_encoder") or explicit).lower()
        software = explicit in {"software", "libx264"} or bool(requirements.get("requires_software_encoder"))
        gpu_required = explicit in {"nvenc", "h264_nvenc"} or bool(requirements.get("requires_nvenc"))
        if software:
            return "cpu", "Coordinator/creator explicitly requires a software encoder", True
        gpu_ready = bool(self.hardware.get("nvenc", {}).get("available"))
        rf = analysis.processing["rf"]
        cq_ready = rf in self.settings.nvenc_cq_by_rf
        mode = self.settings.video_encoder
        if mode not in {"auto", "nvenc", "cpu", "libx264", "x264"}:
            raise ValueError(f"Unsupported LOCALTYDE_VIDEO_ENCODER setting: {mode}")
        if self.settings.cpu_only and not gpu_required:
            return "cpu", "This worker encodes on the CPU", software
        want_gpu = gpu_required or mode == "nvenc" or (mode == "auto" and self.settings.prefer_gpu)
        if want_gpu and gpu_ready and cq_ready:
            return "nvenc", f"Hardware smoke test passed; benchmarked NVENC CQ {self.settings.nvenc_cq_by_rf[rf]} selected for inherited RF {rf}", False
        if gpu_required:
            reason = "NVENC is unavailable" if not gpu_ready else f"no benchmarked CQ mapping for RF {rf}"
            raise ValueError(f"Job requires NVENC but {reason}")
        if want_gpu and not cq_ready:
            return "cpu", f"No benchmarked NVENC CQ mapping exists for RF {rf}; using inherited x264 semantics", False
        if want_gpu and not gpu_ready:
            if not self.settings.allow_cpu_fallback:
                raise ValueError("NVENC is unavailable and CPU fallback is disabled")
            return "cpu", "NVENC hardware smoke test failed; permitted CPU fallback selected", False
        return "cpu", "Software encoder selected by worker configuration", software

    def _engine_settings(self, *, encoder: str):
        ffmpeg = self.settings.ffmpeg_binary or shutil.which("ffmpeg")
        ffprobe = self.settings.ffprobe_binary or shutil.which("ffprobe")
        if not ffmpeg or not ffprobe:
            raise RuntimeError("FFmpeg and FFprobe are required on PATH")
        if self.settings.ffmpeg_binary:
            handbrake = self.settings.handbrake_binary
        else:
            handbrake = self.settings.handbrake_binary or shutil.which("HandBrakeCLI")
        return SimpleNamespace(ffmpeg_binary=ffmpeg, ffprobe_binary=ffprobe, handbrake_binary=handbrake,
                               media_encode_threads=self.settings.cpu_threads_per_encode,
                               media_process_nice=10, telescope_disk_reserve_mb=self.settings.disk_reserve_mb,
                               telescope_progress_interval_seconds=2,
                               video_prep_timeout_seconds=self.settings.video_timeout_seconds,
                               localtyde_video_encoder=encoder,
                               localtyde_nvenc_cq_by_rf=self.settings.nvenc_cq_by_rf,
                               localtyde_use_nvdec=bool(self.hardware.get("nvdec", {}).get("available") and self.settings.nvdec_enabled))

    @staticmethod
    def _meter_progress(stage, meter):
        data = meter.snapshot()
        current = meter.acked if stage == "UPLOADING" else meter.done
        data["bytes_uploaded" if stage == "UPLOADING" else "bytes_received"] = current
        if meter.received is not None:
            data["bytes_received"] = meter.received
        rate = data["bytes_per_second"] or data["average_MBps"] * 1e6
        data["eta_seconds"] = round(max(0, meter.total - meter.done) / rate) if rate > 0 and meter.total else None
        return {"stage": stage, "percent": round(100 * current / meter.total, 2) if meter.total else 0,
                "data": data}

    @asynccontextmanager
    async def _transfer(self, job, stage, semaphore, event):
        attempt = job["attempt_id"]
        queued = time.perf_counter()
        await self._set_stage(job, stage, 0, {})
        stage_delay = time.perf_counter() - queued
        async with semaphore.slot():
            if event.is_set() or time.time() >= job["lease_expires_at"]:
                raise asyncio.CancelledError()
            meter = Transfer("Storage PUT" if stage == "UPLOADING" else "Preparing source")
            self._meters[attempt] = (stage, meter)
            wait = meter.start - queued - stage_delay
            stop = asyncio.Event()

            async def report():
                while True:
                    await self._sleep_or_event(2.5, stop)
                    if event.is_set() or time.time() >= job["lease_expires_at"]:
                        return
                    final = stop.is_set()
                    p = self._meter_progress(stage, meter)
                    before = time.monotonic()
                    await self._set_stage(job, stage, p["percent"], p["data"])
                    meter.api += time.monotonic() - before
                    if final:
                        return

            task = asyncio.create_task(report())
            try:
                yield meter
                meter.end = time.perf_counter()
                stop.set()
                await task
                if event.is_set() or time.time() >= job["lease_expires_at"]:
                    raise asyncio.CancelledError()
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                self._meters.pop(attempt, None)
                summary = dict(meter.snapshot(), capacity_wait_seconds=round(wait, 3),
                               stage_start_seconds=round(stage_delay, 3))
                job["checkpoint"].setdefault("transfers", {})[stage] = summary
                LOG.info("Transfer %s %s", stage, json.dumps(summary))

    async def _set_stage(self, job: dict, stage: str, percent: float, data: dict, *, required: bool = False) -> None:
        """Report progress. Reports are best effort unless the next step depends on one."""
        if stage not in PUBLIC_STAGES:
            stage = "PROCESSING"
        job_id, attempt_id = str(job["job_id"]), str(job["attempt_id"])
        checkpoint = job["checkpoint"]
        if checkpoint.get("output_validated") and stage in VALIDATED_STAGES:
            data = {**data, "validation_passed": True}
        checkpoint["progress_sequence"] = checkpoint.get("progress_sequence", 0) + 1
        pct = round(max(0, min(100, percent)), 2)
        checkpoint["last_progress"] = dict(stage=stage, percent=pct, data=data)
        self.state.update_execution(job_id, attempt_id, status=stage, checkpoint=checkpoint)
        self.state.log_stage(job_id, attempt_id, stage, {**data, "percent": pct})
        if not self._connected and not required:
            return
        payload = {**self._identity_payload(job), "stage": stage, "percent": pct,
                   "sequence": checkpoint["progress_sequence"], "data": data, "reported_at": time.time()}
        for trial in range(3 if required else 1):
            try:
                # A repeat reuses the sequence and idempotency key, so TeleTyde counts it once.
                await asyncio.wait_for(self.coordinator.progress(job_id, payload), 30 if required else 5)
                return
            except Exception as exc:
                if isinstance(exc, CoordinatorError) and (exc.status_code in (401, 403) or exc.code == "STALE_LEASE"):
                    self.state.update_execution(job_id, attempt_id, status="STALE", error=f"Lease lost: {exc}")
                    self._cancel_events.setdefault(job_id, asyncio.Event()).set()
                    raise asyncio.CancelledError()
                LOG.info("Progress report unavailable for %s (%s)", job_id, type(exc).__name__)
                if required and (trial == 2 or not self._is_retryable(exc)):
                    raise
            if required:
                await asyncio.sleep(2 ** trial)

    async def _lease_loop(self, job: dict, cancelled: asyncio.Event) -> None:
        interval = max(5, min(30, self.settings.lease_seconds / 3))
        while not self._fully_stopping.is_set() and not cancelled.is_set():
            await self._sleep_or_event(interval, cancelled)
            if cancelled.is_set():
                return
            try:
                response = await self.coordinator.renew(job["job_id"], attempt_id=job["attempt_id"], lease_id=job["lease_id"])
                job["lease_expires_at"] = float(response["lease_expires_at"])
                self.state.update_execution(job["job_id"], job["attempt_id"], lease_expires_at=job["lease_expires_at"])
                if response.get("cancel_requested") or response.get("renewed") is False:
                    cancelled.set()
            except CoordinatorError as exc:
                if exc.status_code == 409 and job["checkpoint"].get("completion_payload"):
                    return  # The coordinator settles a submitted completion without a live lease.
                if exc.status_code in {401, 403, 409}:
                    self.state.update_execution(job["job_id"], job["attempt_id"], status="STALE", error=str(exc))
                    cancelled.set()
                else:
                    LOG.warning("Lease renewal temporarily failed for %s: %s", job["job_id"], exc)
                    self._fence_expired_lease(job, cancelled)
            except Exception as exc:
                LOG.warning("Lease renewal transport failure for %s: %s", job["job_id"], type(exc).__name__)
                self._fence_expired_lease(job, cancelled)

    def _fence_expired_lease(self, job: dict, cancelled: asyncio.Event) -> None:
        if not job["checkpoint"].get("completion_payload") and float(job.get("lease_expires_at") or 0) <= time.time():
            self.state.update_execution(job["job_id"], job["attempt_id"], status="STALE",
                                        error="Lease expired while coordinator renewal was unavailable")
            cancelled.set()

    async def _await_receipt(self, job_id: str, attempt_id: str) -> None:
        """Hold the slot and the lease until the coordinator has read the object back.

        Large objects take minutes to verify. The payload is already durable,
        so a restart at any point here only asks again.
        """
        def running():
            return not self._handing_over

        stale_since, trial = None, 0
        while error := await guarded(self._send_completion(attempt_id), running):
            if isinstance(error, CoordinatorError) and error.status_code in {409, 422}:
                # The coordinator may still be settling this attempt on its own.
                stale_since = stale_since or time.monotonic()
                if error.status_code == 422 or time.monotonic() - stale_since > 900:
                    self.state.completion_abandoned(job_id, attempt_id, str(error))
                    LOG.error("The coordinator refused the completion of %s: %s", job_id, error)
                    return
            trial += 1
            await guarded(asyncio.sleep(min(30, 2 ** trial)), running)

    async def _send_completion(self, attempt_id: str) -> Exception | None:
        """Try once. Returns None when nothing is pending any more."""
        row = self.state.pending_completion(attempt_id)
        if not row:
            return None
        try:
            await self._submit_completion(row["job_id"], attempt_id, row["payload"])
        except Exception as exc:
            self.state.completion_failed(attempt_id, str(exc) or type(exc).__name__)
            LOG.warning("Waiting for the coordinator to verify %s (%s)", row["job_id"], type(exc).__name__)
            return exc
        return None

    async def _submit_completion(self, job_id: str, attempt_id: str, payload: dict) -> None:
        before = time.monotonic()
        response = await self.coordinator.complete(job_id, payload)
        if (response.get("acknowledged") is not True or response.get("status") != "COMPLETED"
                or response.get("storage_verified") is not True
                or response.get("verified_sha256") != payload["sha256"]
                or str(response.get("attempt_id")) != str(attempt_id)
                or str(response.get("job_id")) != str(job_id)):
            raise CoordinatorError("Coordinator did not durably acknowledge completion", code="ACK_NOT_DURABLE")
        row = self.state.get_execution(job_id, attempt_id)
        response["verification_request_seconds"] = round(time.monotonic()-before, 3)
        response["claim_to_receipt_seconds"] = round(time.time()-row["created_at"], 3)
        response["receipt_wait_seconds"] = round(time.time()-datetime.fromisoformat(payload["completed_at"]).timestamp(), 3)
        LOG.info("Receipt verified in %.3fs, claim to receipt %.3fs", response["receipt_wait_seconds"],
                 response["claim_to_receipt_seconds"])
        self.state.completion_acknowledged(job_id, attempt_id, response)
        self.state.log_stage(job_id, attempt_id, "COMPLETED", {"acknowledged": True, "duplicate": response.get("duplicate", False)})
        row = self.state.get_execution(job_id, attempt_id)
        checkpoint = row.get("checkpoint", {}) if row else {}
        output_path = checkpoint.get("output_path") or checkpoint.get("source_path")
        if output_path:
            self._cleanup_job_directory(Path(output_path).parent)

    def _identity_payload(self, job: dict, *, reason: str | None = None) -> dict:
        payload = {"worker_id": self.settings.worker_id, "attempt_id": job["attempt_id"], "lease_id": job["lease_id"]}
        if reason:
            payload["reason"] = reason
        return payload

    def _validated_file_checkpoint(self, path: Path, checkpoint: dict, prefix: str) -> bool:
        stored_path = checkpoint.get(f"{prefix}_path")
        digest = checkpoint.get(f"{prefix}_sha256")
        size = checkpoint.get(f"{prefix}_size_bytes")
        if not stored_path or Path(stored_path).resolve() != path.resolve() or not path.is_file() or path.is_symlink():
            return False
        if size is not None and path.stat().st_size != int(size):
            return False
        if digest and sha256_file(path) != digest:
            return False
        return True

    def _cleanup_job_directory(self, directory: Path) -> None:
        root = self.settings.work_dir.resolve()
        if not directory.exists():
            return
        resolved = directory.resolve()
        if root not in resolved.parents or directory.is_symlink() or not directory.is_dir():
            raise RuntimeError("Refusing cleanup outside the LocalTyde work root")
        shutil.rmtree(resolved)
        job_parent = resolved.parent
        if job_parent != root and root in job_parent.parents and job_parent.is_dir() and not any(job_parent.iterdir()):
            job_parent.rmdir()

    def _cleanup_attempt(self, job_id: str, attempt_id: str) -> None:
        directory = self.settings.work_dir / _hash_id(str(job_id)) / _hash_id(str(attempt_id))
        try:
            self._cleanup_job_directory(directory)
        except Exception:
            LOG.exception("Could not remove temporary files for job %s attempt %s", job_id, attempt_id)

    async def _sleep_or_stop(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=max(0, seconds))
        except asyncio.TimeoutError:
            pass

    async def _sleep_or_event(self, seconds: float, event: asyncio.Event) -> None:
        try:
            await asyncio.wait_for(event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    def job_view(self, row: dict) -> dict:
        """What an operator may see about one attempt. Never a URL, token or lease secret."""
        job, checkpoint = row["job"], row["checkpoint"]
        source, meta = job.get("source") or {}, job.get("metadata") or {}
        progress = checkpoint.get("last_progress") or {}
        live = self._meters.get(row["attempt_id"])
        if live:
            progress = self._meter_progress(*live)
        data = progress.get("data") or {}
        active = row["status"] not in {"COMPLETED", "FAILED", "RELEASED", "CANCELLED", "STALE"}
        name = source.get("file_name") or (checkpoint.get("source_info") or {}).get("file_name")
        done = data.get("bytes_uploaded", data.get("bytes_received"))
        total = source.get("size_bytes") or data.get("bytes_total")
        return {
            "job_id": row["job_id"], "attempt_id": row["attempt_id"], "status": row["status"], "active": active,
            "kind": "migration" if migration.is_migration(job) else "ordinary",
            "title": str(meta.get("title") or name or "Untitled file")[:200], "file_name": name,
            "mode": (job.get("processing") or {}).get("mode"), "stage": progress.get("stage") or row["status"],
            "percent": 100 if row["status"] == "COMPLETED" else progress.get("percent") or 0,
            "bytes_done": total if row["status"] == "COMPLETED" else done, "bytes_total": total,
            "bytes_received": data.get("bytes_received"), "bytes_per_second": data.get("bytes_per_second") if live else None,
            "eta_seconds": data.get("eta_seconds") if live else None, "idle_seconds": data.get("idle_seconds") if live else None,
            "elapsed_seconds": round((time.time() if active else row["updated_at"]) - row["created_at"]),
            "transfer_retries": data.get("retries"), "retry_count": checkpoint.get("retry_count") or 0,
            "route": (checkpoint.get("processing_result") or {}).get("delivery_path") or data.get("route"),
            "sha256": checkpoint.get("source_sha256") or checkpoint.get("output_sha256"),
            "target": (job.get("storage") or {}).get("target"), "portal_source_id": job.get("portal_source_id"),
            "origin_source_id": meta.get("origin_source_id"), "error": safe_text(row["last_error"]),
            "created_at": row["created_at"], "updated_at": row["updated_at"],
            "lease_expires_at": row["lease_expires_at"] if active else None}

    def status(self) -> dict:
        slots, limits = self._free_slots(), self.runtime_limits
        failed = [self.job_view(row) for row in self._failed_jobs()]
        day = self.state.totals(time.time() - 86400)
        ordinary = slots["active"] - slots["migrations"]
        return {
            "worker": {"id": self.settings.worker_id, "name": self.settings.display_name, "version": WORKER_VERSION,
                       "phase": self.phase, "started_at": self.started_at},
            "connection": {"connected": self._connected, "last_heartbeat": self._last_heartbeat,
                           "error": safe_text(self._connection_error), "coordinator": self.settings.coordinator_url,
                           "token_configured": bool(self.settings.worker_token)},
            "intake": self.intake(),
            "slots": {"migration": {"used": slots["migrations"],
                                    "limit": limits["migration_slots"] if self.settings.migration_enabled else 0},
                      "ordinary": {"used": ordinary, "limit": limits["ordinary_slots"]},
                      "encoding": {"used": self._cpu_sem.active + self._gpu_sem.active,
                                   "limit": limits["max_cpu_jobs"] + (0 if self.settings.cpu_only else limits["max_gpu_jobs"])}},
            "limits": dict(limits), "resources": {**resources(self.settings),
                                                  "reserved_bytes": sum(self._disk_reservations.values()),
                                                  "memory_reserve_bytes": self.settings.memory_reserve_mb * MIB},
            "jobs": [self.job_view(row) for row in self.state.active_executions()],
            "failed_jobs": len(failed), "failed": failed, "pending_receipts": self.state.pending_completion_count(),
            "day": {"completed": day.get("COMPLETED", {}).get("count", 0), "bytes": day.get("COMPLETED", {}).get("bytes", 0),
                    "failed": day.get("FAILED", {}).get("count", 0)},
            "server_time": time.time()}

    def history(self, *, state: str = "all", kind: str = "all", query: str = "", limit: int = 100) -> list[dict]:
        rows = [self.job_view(row) for row in self.state.recent_jobs(limit=500)]
        groups = {"active": lambda job: job["active"], "completed": lambda job: job["status"] == "COMPLETED",
                  "failed": lambda job: job["status"] in {"FAILED", "STALE"},
                  "released": lambda job: job["status"] in {"RELEASED", "CANCELLED"}}
        query = query.strip().lower()
        return [job for job in rows if (state == "all" or groups[state](job)) and kind in ("all", job["kind"])
                and (not query or any(query in str(job[key] or "").lower() for key in
                                      ("title", "file_name", "job_id", "attempt_id", "portal_source_id", "origin_source_id")))
                ][:limit]

    def inspect(self, job_id: str) -> dict:
        rows = self.state.attempts(job_id)
        if not rows:
            raise LookupError("This worker has no record of that job")
        return {"job_id": job_id, "attempts": [dict(self.job_view(row), stages=row["stages"],
                                                    timings=row["checkpoint"].get("timings") or {}) for row in rows]}
