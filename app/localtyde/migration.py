"""Byte-preserving storage migration: inspect only, never change the movie."""
from __future__ import annotations

import asyncio
import hashlib
import shutil
import time
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from app.localtyde.protocol import CoordinatorError
from app.localtyde.transfers import RetryBudgetExhausted, disk_call, retry_delay
from app.localtyde.uploader import put_part, signed_url
from app.media_probe import probe_media
from app.mp4_layout import Mp4Layout, is_strict, playable_video
from app.remote_url import RemoteUrlChangedError, RemoteUrlClient, RemoteUrlRetryableError

PURPOSE = "storage_migration"
MIB = 1024 ** 2
# Head and index sample. The largest accepted MP4 index is 64 MiB.
SAMPLE_BYTES = 96 * MIB
LANES = 2
SIGN_AHEAD = 6


def is_migration(job: dict) -> bool:
    return PURPOSE in (job.get("purpose"), (job.get("metadata") or {}).get("purpose"))


def streams(job: dict) -> bool:
    return is_migration(job) and (job.get("stream_upload") or {}).get("version") == 1


def part_size(total: int, configured: int) -> int:
    """S3 allows 10,000 parts. Leave room rather than sit on the limit."""
    return max(configured, -(-total // 9000 // MIB) * MIB)


def buffer_bytes(configured_mb: int) -> int:
    """Memory one stream may hold: parts being sent, one queued, one filling."""
    return (LANES + 2) * configured_mb * MIB


def inspect_sample(ffprobe: str | None, path: Path, strict: bool = True) -> dict:
    ffprobe = ffprobe or shutil.which("ffprobe")
    if not ffprobe:
        raise RuntimeError("ffprobe is required to check a migrated video")
    return playable_video(probe_media(ffprobe, path), strict=strict)


def inspect_file(ffprobe: str | None, path: Path, strict: bool = True) -> dict:
    """The staged route applies the same checks to the downloaded original."""
    layout = Mp4Layout(path.stat().st_size, strict=strict)
    with path.open("rb") as handle:
        while chunk := handle.read(4 * MIB):
            layout.feed(chunk)
    return {**layout.finish(), **inspect_sample(ffprobe, path, strict)}


class StreamTransfer:
    """Read the original once and send the same bytes on, part by part.

    Every byte is hashed and walked in order before its part is sent. Nothing
    is committed here: the coordinator completes the upload only after the full
    digest and the media check exist, and then reads the stored object back.
    """

    def __init__(self, *, job, coordinator, http, meter, live, checkpoint, sample: Path, ffprobe, part_bytes: int,
                 mock_mode=False, source_client=None):
        self.job, self.coordinator, self.http = job, coordinator, http
        self.meter, self.live, self.checkpoint = meter, live, checkpoint
        self.sample, self.ffprobe, self.mock_mode = sample, ffprobe, mock_mode
        self.state = job.setdefault("checkpoint", {})
        self.total = int(job["source"]["size_bytes"])
        self.part = int(self.state.get("part_size_bytes") or part_size(self.total, part_bytes))
        self.count = -(-self.total // self.part)
        self.done: dict[int, dict] = {}
        # Parts an earlier run of this same attempt stored.
        self.previous = {int(row["part_number"]): row for row in self.state.get("completed_parts") or []
                         if self.state.get("upload_id")}
        self.confirmed: set[int] = set()
        self.sent: dict[int, int] = {}
        self.urls: dict[int, tuple[dict, float]] = {}
        self.signing = asyncio.Lock()
        self.source = source_client or RemoteUrlClient(SimpleNamespace(telescope_remote_chunk_size=MIB))

    def length(self, number: int) -> int:
        return min(self.part, self.total - (number - 1) * self.part)

    async def run(self) -> dict:
        self.meter.route, self.meter.total = "One-pass stream", self.total
        self.meter.received = self.meter.acked = 0
        try:
            probe = await self._inspect_source()
            if self.previous:
                # The whole movie is read and hashed again. Only stored parts are not resent.
                await self._sign([1], claimed=sorted(self.previous))
            digest, media = await self._transfer(probe)
        finally:
            await self.source.aclose()
        if set(self.done) != set(range(1, self.count + 1)) or self.meter.acked != self.total:
            raise RuntimeError("The upload is missing parts")
        return {"sha256": digest, "media": media, "etag": probe.etag, "last_modified": probe.last_modified,
                "upload": {"upload_id": self.state["upload_id"], "object_key": self.state["object_key"],
                           "storage_target": self.job["storage"]["target"], "size_bytes": self.total, "sha256": digest,
                           "parts": [self.done[number] for number in sorted(self.done)],
                           "mime_type": self.job["source"]["mime_type"], "filename": self.job["source"]["file_name"]}}

    async def _inspect_source(self):
        """The bytes must still be the exact version the coordinator approved."""
        for trial in range(4):
            try:
                probe = await self.source.inspect(self.job["source"]["url"])
                break
            except RemoteUrlRetryableError:
                if trial == 3:
                    raise RetryBudgetExhausted("The original did not respond") from None
                self.meter.retries += 1
                await asyncio.sleep(2 ** trial)
        pinned = self.job["source"].get("validators") or {}
        if probe.content_length != self.total:
            raise RemoteUrlChangedError(f"The original is {probe.content_length} bytes; {self.total} were approved")
        for name in ("etag", "last_modified"):
            if pinned.get(name) and pinned[name] != getattr(probe, name):
                raise RemoteUrlChangedError("The original changed after it was approved")
        return probe

    async def _read(self, probe):
        """Yield the original in order, resuming only the identical version."""
        offset = failures = 0
        while offset < self.total:
            before = offset
            try:
                async for chunk in self.source.iter_bytes(probe, offset=offset):
                    if not self.live():
                        raise asyncio.CancelledError()
                    self.meter.count(len(chunk))
                    offset += len(chunk)
                    if offset > self.total:
                        raise RemoteUrlChangedError("The original sent more bytes than approved")
                    self.meter.received = offset
                    yield chunk
                if offset < self.total:
                    raise RemoteUrlRetryableError("The original ended early")
            except RemoteUrlRetryableError as exc:
                failures = 1 if offset - before > 8 * MIB else failures + 1
                if failures > 5 or (offset and not (probe.accept_ranges and (probe.etag or probe.last_modified))):
                    raise RetryBudgetExhausted(f"The original stopped after {offset} of {self.total} bytes") from exc
                self.meter.retries += 1
                await asyncio.sleep(min(30, 2 ** failures))

    async def _transfer(self, probe):
        parts: asyncio.Queue = asyncio.Queue(maxsize=1)
        strict = is_strict(self.job.get("metadata"))
        digest, layout = hashlib.sha256(), Mp4Layout(self.total, self.sample, strict=strict)

        def digest_and_walk(piece: bytes):
            digest.update(piece)
            layout.feed(piece)

        async def read():
            buffer, number = bytearray(), 1
            async for chunk in self._read(probe):
                buffer += chunk
                while len(buffer) >= self.length(number):
                    piece = bytes(memoryview(buffer)[:self.length(number)])
                    del buffer[:len(piece)]
                    await disk_call(digest_and_walk, piece)
                    await parts.put((number, piece))
                    number += 1
                    if number > self.count:
                        break
            if buffer or number <= self.count:
                raise RemoteUrlChangedError("The original did not match its approved size")
            media = {**layout.finish(), **await asyncio.to_thread(inspect_sample, self.ffprobe, self.sample, strict)}
            for _ in range(LANES):
                await parts.put(None)
            return digest.hexdigest(), media

        async def send():
            while (item := await parts.get()) is not None:
                await self._send(*item)

        tasks = [asyncio.create_task(read())] + [asyncio.create_task(send()) for _ in range(LANES)]
        try:
            return (await asyncio.gather(*tasks))[0]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            layout.close()

    async def _send(self, number: int, piece: bytes):
        stored = self.previous.get(number)
        if stored and number in self.confirmed and await asyncio.to_thread(self._same_bytes, piece, stored):
            await self._record(number, stored["etag"], len(piece))
            return
        for trial in range(6):
            if not self.live():
                raise asyncio.CancelledError()
            url, headers = await self._authorization(number)
            response, etag = await put_part(self.http, url, headers, piece, self.live,
                                            lambda sent: self._sending(number, sent))
            if etag:
                await self._record(number, etag, len(piece))
                return
            if response is not None and response.status_code in (401, 403):
                self.urls.pop(number, None)  # An expired signature. Ask for a new one.
            elif response is not None and response.status_code not in {408, 425, 429, 500, 502, 503, 504}:
                raise ValueError(f"Storage rejected part {number} with HTTP {response.status_code}")
            self.meter.retries += 1
            await asyncio.sleep(retry_delay(response, trial))
        raise RetryBudgetExhausted(f"Storage did not accept part {number}")

    @staticmethod
    def _same_bytes(piece: bytes, stored: dict) -> bool:
        """After a restart, keep a stored part only if it is provably these bytes."""
        md5 = hashlib.md5(piece, usedforsecurity=False).hexdigest()
        return stored.get("size_bytes") == len(piece) and str(stored.get("etag") or "").strip('"').lower() == md5

    def _sending(self, number: int, sent: int):
        self.meter.count(max(0, sent - self.sent.get(number, 0)))
        self.sent[number] = sent
        self.meter.update(sum(self.sent.values()), self.total)

    async def _record(self, number: int, etag: str, size: int):
        self.done[number] = {"part_number": number, "etag": etag, "size_bytes": size}
        self.urls.pop(number, None)
        self.sent[number] = size
        self.meter.acked += size
        self.meter.update(sum(self.sent.values()), self.total)
        known = {**self.previous, **self.done}
        self.state["completed_parts"] = [known[n] for n in sorted(known)]
        await self.checkpoint(self.state)

    async def _authorization(self, number: int):
        async with self.signing:
            item = self.urls.get(number)
            # A signature must outlive the start of the request, not the whole part.
            if not item or item[1] - time.time() < 15:
                ahead = [n for n in range(number, min(self.count, number + SIGN_AHEAD) + 1) if n not in self.done]
                await self._sign(ahead)
                item = self.urls[number]
        return signed_url(item[0], self.coordinator.base_url, self.length(number), self.mock_mode)

    async def _sign(self, numbers: list[int], claimed: list[int] | None = None):
        source, attempt = self.job["source"], str(self.job["attempt_id"])
        payload = {"worker_id": self.coordinator.worker_id, "attempt_id": attempt, "lease_id": self.job["lease_id"],
                   "storage_target": self.job["storage"]["target"], "file_name": source["file_name"],
                   "mime_type": source["mime_type"], "file_size_bytes": self.total, "part_size_bytes": self.part,
                   "source_identity": self.job["stream_upload"]["source_identity"],
                   "upload_id": self.state.get("upload_id"),
                   "completed_part_numbers": claimed or sorted(self.done), "part_numbers": numbers}
        key = f"stream-intent:{attempt}:{uuid4()}"
        for trial in range(4):
            try:
                upload = (await self.coordinator.stream_intent(str(self.job["job_id"]), payload, idempotency_key=key))["upload"]
                break
            except CoordinatorError as exc:
                if trial == 3 or exc.status_code not in {None, 408, 429, 500, 502, 503, 504}:
                    raise
                self.meter.retries += 1
                await asyncio.sleep(2 ** trial)
        if (upload.get("target") != payload["storage_target"] or attempt not in str(upload.get("object_key"))
                or upload.get("part_size_bytes") != self.part or not upload.get("upload_id")):
            raise ValueError("The upload authorization does not match this attempt")
        if self.state.get("upload_id") not in (None, upload["upload_id"]):
            # The provider lost the old multipart upload. Its parts are gone too.
            if self.done:
                raise RetryBudgetExhausted("Storage replaced the unfinished upload")
            self.previous = {}
        elif self.state.get("object_key") not in (None, upload["object_key"]):
            raise ValueError("The object changed for the same upload")
        self.confirmed = set(upload.get("stored_part_numbers") or [])
        for item in upload.get("parts") or []:
            self.urls[int(item["part_number"])] = (item, float(upload["expires_at"]))
        if self.state.get("upload_id") != upload["upload_id"]:
            self.state.update(upload_id=upload["upload_id"], object_key=upload["object_key"], part_size_bytes=self.part)
            await self.checkpoint(self.state)
