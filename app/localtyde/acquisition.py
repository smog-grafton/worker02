from __future__ import annotations

import asyncio
import os
import shutil
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Awaitable, Callable

from app.filename import storage_safe_filename
from app.link_parser import parse_telegram_reference
from app.remote_url import RemoteUrlClient, RemoteUrlRetryableError
from app.localtyde.localtyde_ranges import RelayDownloader, strong_etag
from app.localtyde.transfers import RetryBudgetExhausted, Transfer, disk_call, guarded, together
from app.localtyde.limits import AdjustableLimiter


Progress = Callable[[int, int | None], Awaitable[None]]


class SourceAcquirer:
    def __init__(self, settings, *, mock_mode: bool = False) -> None:
        self.settings, self.mock_mode = settings, mock_mode
        self.lanes = AdjustableLimiter(min(2, settings.max_downloads))
        self.relay = None
        self._tg = None
        self._tg_lock = asyncio.Lock()

    async def aclose(self):
        if self.relay:
            await self.relay.aclose()
        if self._tg:
            await self._tg.disconnect()

    async def download(self, job: dict, target: Path, progress: Progress,
                       cancelled: Callable[[], bool], max_bytes: int, *, report=None) -> dict:
        source = job.get("source") or {}
        kind = source.get("type")
        report = report or Transfer(kind)
        def live():
            return not cancelled() and time.time() < float(job["lease_expires_at"])
        if not live():
            raise asyncio.CancelledError()
        if kind == "local_file" and self.mock_mode:
            return await self._local_file(source, target, progress, cancelled, max_bytes)
        if self.relay is None:
            self.relay = RelayDownloader(self.settings, self.lanes)
        if kind == "remote_url":
            return await guarded(self._remote(job, target, max_bytes, report, live), live)
        if kind != "telegram":
            raise ValueError("Unsupported source type for this worker")
        if source.get("download_url") and self.settings.transfer_mode != "original":
            report.route = "Telegram relay"
            size = await self.relay.download(job, target, max_bytes, live, report)
            ref = source.get("reference") or {}
            return {"source_type": "telegram", "file_name": storage_safe_filename(source.get("file_name") or "telegram.media"),
                    "mime_type": source.get("mime_type") or "application/octet-stream", "size_bytes": size,
                    "telegram_message_id": ref.get("message_id") if isinstance(ref, dict) else None,
                    "telegram_peer_id": ref.get("peer_id") if isinstance(ref, dict) else None}
        report.route = "Telegram direct"
        return await guarded(self._telegram(source, target, report, live, max_bytes), live)

    async def _remote(self, job, target, max_bytes, report, live):
        report.route = "Remote HTTP"
        client = RemoteUrlClient(SimpleNamespace(telescope_remote_chunk_size=512*1024))
        part = target.with_suffix(".remote.part")
        try:
            async with report.lane(self.lanes):
                probe = await client.inspect(job["source"]["url"])
            size = probe.content_length
            if size is not None and not 0 < size <= max_bytes:
                raise ValueError("Remote file outside source size policy")
            if (self.settings.transfer_mode in {"auto", "dual"} and probe.accept_ranges
                    and strong_etag(probe.etag) and size and size >= 2*self.relay.part):
                size = await self.relay.download(job, target, max_bytes, live, report, remote=client, probe=probe)
            else:
                for trial in range(4):
                    try:
                        current = part.stat().st_size if (trial and part.exists() and strong_etag(probe.etag)
                                  and probe.accept_ranges and size and part.stat().st_size < size) else 0
                        report.resume(current)
                        async with report.lane(self.lanes):
                            with part.open("ab" if current else "wb") as handle:
                                async for chunk in client.iter_bytes(probe, offset=current):
                                    if not live():
                                        raise asyncio.CancelledError()
                                    report.count(len(chunk))
                                    current += len(chunk)
                                    if current > min(max_bytes, size or max_bytes):
                                        raise ValueError("Remote file exceeds size limit")
                                    self._check_disk_reserve(len(chunk))
                                    await report.write(handle, chunk)
                                    report.update(current, size)
                                await disk_call(handle.flush)
                                await disk_call(os.fsync, handle.fileno())
                        if not current or (size is not None and current != size):
                            raise RemoteUrlRetryableError("Incomplete remote file")
                        if not live():
                            raise asyncio.CancelledError()
                        part.replace(target)
                        size = current
                        break
                    except RemoteUrlRetryableError:
                        if trial == 3:
                            raise RetryBudgetExhausted("Remote retry budget exhausted") from None
                        report.retries += 1
                        await asyncio.sleep(2 ** trial)
            return {"source_type": "remote_url", "file_name": storage_safe_filename(probe.file_name),
                    "mime_type": probe.content_type, "size_bytes": size, "etag": probe.etag,
                    "last_modified": probe.last_modified, "resumable": probe.accept_ranges}
        finally:
            await client.aclose()

    async def _local_file(self, source: dict, target: Path, progress: Progress,
                          cancelled: Callable[[], bool], max_bytes: int) -> dict:
        raw_path = Path(str(source.get("path") or "")).expanduser()
        if raw_path.is_symlink():
            raise ValueError("Mock source must not be a symbolic link")
        input_path = raw_path.resolve()
        if not input_path.is_file():
            raise ValueError("Mock source must be a regular local file")
        size = input_path.stat().st_size
        if size > max_bytes:
            raise ValueError(f"Source size {size} exceeds coordinator limit {max_bytes}")
        def copy() -> None:
            current = 0
            with input_path.open("rb") as src, target.open("wb") as dst:
                while True:
                    if cancelled():
                        raise asyncio.CancelledError()
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    dst.write(chunk)
                    current += len(chunk)
                    # Caller is a mock integration; size is usually small.
                dst.flush()
                os.fsync(dst.fileno())
        await asyncio.to_thread(copy)
        await progress(size, size)
        return {"source_type": "local_file", "file_name": storage_safe_filename(source.get("file_name") or input_path.name),
                "mime_type": source.get("mime_type") or "application/octet-stream", "size_bytes": size,
                "source_sha256": None}

    async def _telegram(self, source, target, report, live, max_bytes):
        from telethon import TelegramClient, errors, utils
        from telethon.client.downloads import MAX_CHUNK_SIZE

        reference = parse_telegram_reference(source.get("telegram_url") or source.get("url"))
        async with self._tg_lock:
            if not self._tg:
                self._tg = TelegramClient(str(self.settings.telegram_session_path),
                                          self.settings.tg_api_id, self.settings.tg_api_hash,
                                          receive_updates=False, flood_sleep_threshold=0)
            client = self._tg
            if not client.is_connected():
                await client.connect()
                if not await client.is_user_authorized():
                    await client.disconnect()
                    raise RuntimeError("Dedicated LocalTyde Telegram session is not authorized")
        entity = await client.get_entity(reference.entity_reference)
        message = await client.get_messages(entity, ids=reference.message_id)
        if not message or not message.media or not message.file:
            raise ValueError("No downloadable Telegram media")
        expected = int(message.file.size or 0)
        if not 0 < expected <= max_bytes or int(source.get("size_bytes") or expected) != expected:
            raise ValueError("Telegram source size mismatch or exceeds policy")
        report.total = expected
        doc = str(getattr(message.document, "id", ""))
        part = target.with_suffix(".telegram.part")
        identity = part.with_suffix(".document")
        target.parent.mkdir(parents=True, exist_ok=True)
        mode = self.settings.transfer_mode
        block = min(MAX_CHUNK_SIZE, (256 if mode == "original" else 512)*1024)
        offset = 0
        if doc and part.exists() and identity.exists() and identity.read_text() == doc:
            offset = min(expected, part.stat().st_size) // block * block
        report.resume(offset)
        dc_id, location = utils.get_input_location(message.media)

        async def fetch(pos):
            async with report.lane(self.lanes):
                if not live():
                    raise asyncio.CancelledError()
                stream = client.iter_download(location, offset=pos, limit=1, request_size=block,
                                              chunk_size=block, file_size=expected, dc_id=dc_id)
                try:
                    data = await asyncio.wait_for(anext(stream.__aiter__()), 90)
                    report.count(len(data))
                    if len(data) != min(block, expected-pos):
                        raise ConnectionError("Incomplete Telegram chunk")
                    return data
                finally:
                    await stream.close()

        with part.open("r+b" if offset else "wb") as out:
            out.truncate(offset)
            out.seek(offset)
            identity.write_text(doc)
            dual = mode in {"dual", "auto"} and expected-offset >= 8*block and self.lanes.limit > 1
            started, sample_start = time.perf_counter(), offset
            solo = None
            while offset < expected:
                if not live():
                    raise asyncio.CancelledError()
                try:
                    width = 2 if dual and (mode == "dual" or solo) else 1
                    chunks = await together(*(fetch(pos) for pos in range(offset, min(expected, offset+width*block), block)))
                except (ConnectionError, TimeoutError, errors.TimedOutError, errors.FloodWaitError, StopAsyncIteration) as exc:
                    if report.retries >= 4:
                        raise RetryBudgetExhausted("Telegram retry budget exhausted") from None
                    dual = False
                    delay = getattr(exc, "seconds", 2 ** report.retries)
                    report.retries += 1
                    await asyncio.sleep(delay)
                    continue
                for chunk in chunks:
                    self._check_disk_reserve(len(chunk))
                    await report.write(out, chunk)
                    offset += len(chunk)
                    report.update(offset, expected)
                if dual and mode == "auto" and offset-sample_start >= 4*1024*1024:
                    speed = (offset-sample_start) / (time.perf_counter()-started)
                    if solo and speed < solo*1.1:
                        dual = False
                    solo = solo or speed
                    started, sample_start = time.perf_counter(), offset
            await disk_call(out.flush)
            await disk_call(os.fsync, out.fileno())
        if not live():
            raise asyncio.CancelledError()
        if part.stat().st_size != expected:
            raise ValueError("Telegram size verification failed")
        part.replace(target)
        identity.unlink(missing_ok=True)
        name = storage_safe_filename(message.file.name or f"telegram-{reference.message_id}.media")
        return {"source_type": "telegram", "file_name": name,
                "mime_type": message.file.mime_type or "application/octet-stream",
                "size_bytes": expected, "telegram_message_id": reference.message_id,
                "telegram_peer_id": reference.peer_id, "telegram_document_id": doc}

    def _check_disk_reserve(self, amount=0) -> None:
        reserve = int(getattr(self.settings, "disk_reserve_mb", 10240)) * 1024 * 1024
        if shutil.disk_usage(self.settings.work_dir).free < reserve + amount:
            raise OSError("LocalTyde disk safety reserve reached; source partial retained for retry")


async def authorize_dedicated_telegram_session(settings) -> None:
    """Interactive one-time authorization; uses only LocalTyde's private session path."""
    if not settings.tg_api_id or not settings.tg_api_hash or not settings.tg_phone:
        raise RuntimeError("Configure TG_API_ID, TG_API_HASH and TG_PHONE before Telegram login")
    from telethon import TelegramClient

    client = TelegramClient(str(settings.telegram_session_path), settings.tg_api_id, settings.tg_api_hash)
    await client.start(phone=settings.tg_phone)
    try:
        print("Dedicated LocalTyde Telegram authorization is ready.")
    finally:
        await client.disconnect()
