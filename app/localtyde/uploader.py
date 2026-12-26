from __future__ import annotations

import asyncio
import hashlib
import mimetypes
from pathlib import Path
import time
from typing import Awaitable, Callable
from urllib.parse import urljoin, urlsplit
from uuid import uuid4

import httpx

from app.localtyde.protocol import CoordinatorClient, CoordinatorError
from app.localtyde.limits import AdjustableLimiter
from app.localtyde.transfers import RetryBudgetExhausted, Transfer, disk_call, guarded, retry_delay, together


class _Refresh(Exception):
    pass


PartCheckpoint = Callable[[dict], Awaitable[None]]
ProgressCallback = Callable[[int, int], Awaitable[None]]


class PresignedMultipartUploader:
    """Upload directly to coordinator-authorized object URLs; no bucket keys."""

    def __init__(self, coordinator: CoordinatorClient, *, part_size_mb: int = 32,
                 mock_mode: bool = False, client: httpx.AsyncClient | None = None, lanes=2):
        self.lanes = AdjustableLimiter(min(2, lanes))
        self.coordinator = coordinator
        self.part_size = max(5, int(part_size_mb)) * 1024 * 1024
        self.mock_mode = mock_mode
        self.client = client or httpx.AsyncClient(timeout=httpx.Timeout(180, connect=20), follow_redirects=False)
        self._owns_client = client is None

    async def aclose(self) -> None:
        if self._owns_client:
            await self.client.aclose()

    async def upload(self, *, job: dict, path: Path, filename: str, mime_type: str, sha256: str,
                     completed_parts: list[dict] | None, checkpoint: PartCheckpoint,
                     progress: ProgressCallback, cancelled: Callable[[], bool], report=None) -> dict:
        size = path.stat().st_size
        meter = report or Transfer("Storage PUT", size)
        meter.total = size
        state = job.setdefault("checkpoint", {})
        existing = {int(row["part_number"]): row for row in completed_parts or []} if state.get("upload_id") else {}
        lock = asyncio.Lock()
        sent = {}
        attempt = str(job["attempt_id"])

        def live():
            return not cancelled() and time.time() < float(job["lease_expires_at"])

        async def run():
            renewal = stalled = 0
            # TeleTyde signs parts for at most two minutes, so a large file needs
            # many renewals. Give up only when they stop confirming new parts.
            while stalled < 5:
                if not live():
                    raise asyncio.CancelledError()
                key = f"upload-intent:{attempt}:{uuid4()}"
                payload = {"worker_id": self.coordinator.worker_id, "attempt_id": attempt,
                           "lease_id": job["lease_id"], "storage_target": job["storage"]["target"],
                           "file_name": filename, "mime_type": mime_type, "file_size_bytes": size,
                           "sha256": sha256, "part_size_bytes": state.get("part_size_bytes") or self.part_size,
                           "upload_id": state.get("upload_id"), "completed_part_numbers": sorted(existing)}
                # Retry an ambiguous transport failure with the exact same request and key.
                for trial in range(3):
                    try:
                        intent = await self.coordinator.upload_intent(str(job["job_id"]), payload, idempotency_key=key)
                        break
                    except CoordinatorError as exc:
                        if trial == 2 or exc.status_code not in {None, 408, 500, 502, 503, 504}:
                            raise
                        meter.retries += 1
                        await asyncio.sleep(2**trial)
                upload = intent.get("upload") or {}
                uid = str(upload.get("upload_id") or "")
                obj = str(upload.get("object_key") or "")
                part = int(upload.get("part_size_bytes") or 0)
                expiry = float(upload.get("expires_at") or 0)
                parts = upload.get("parts")
                if (not uid or attempt not in obj or part < 5*1048576 or not isinstance(parts, list)
                        or upload.get("target") != payload["storage_target"]):
                    raise ValueError("Invalid upload authorization or destination")
                if uid != state.get("upload_id"):
                    existing.clear()
                elif part != state.get("part_size_bytes") or obj != state.get("object_key"):
                    raise ValueError("Multipart boundaries or object changed for the same upload")
                numbers = set(range(1, (size+part-1)//part+1))
                urls = {int(item["part_number"]): item for item in parts}
                if len(urls) != len(parts) or set(urls) | set(existing) != numbers:
                    raise ValueError("Missing or duplicate multipart authorization")
                def length(n):
                    return min(part, size-(n-1)*part)
                if any(r.get("size_bytes") != length(n) or not r.get("etag") for n,r in existing.items()):
                    raise ValueError("Invalid multipart checkpoint")
                sent.clear()
                sent.update({n:length(n) for n in existing})
                meter.acked = sum(sent.values())
                if not renewal:
                    meter.resume(meter.acked)
                else:
                    meter.update(meter.acked, size)

                async def persist():
                    data = dict(upload_id=uid, object_key=obj, part_size_bytes=part,
                                completed_parts=[existing[k] for k in sorted(existing)],
                                upload_target=upload["target"], upload_authorization_expires_at=expiry,
                                upload_intent_idempotency_key=key)
                    state.update(data)
                    await checkpoint(data)
                await persist()
                pending = iter(sorted(numbers-set(existing)))
                confirmed = len(existing)
                expired = False

                async def lane():
                    nonlocal expired
                    for n in pending:
                        async with meter.lane(self.lanes):
                            if not live():
                                raise asyncio.CancelledError()
                            if expiry and time.time() + 2 >= expiry:
                                # Let the other lane finish the part it is sending.
                                expired = True
                                return
                            etag = await self._put(urls[n], path, (n-1)*part, length(n), n, sent,
                                                   meter, live, expiry)
                            if not live():
                                raise asyncio.CancelledError()
                            async with lock:
                                existing[n] = dict(part_number=n, etag=etag, size_bytes=length(n))
                                meter.acked += length(n)
                                await persist()
                                await progress(meter.acked, size)
                try:
                    await together(*(lane() for _ in range(self.lanes.limit)))
                except _Refresh:
                    expired = True
                    meter.retries += 1
                if expired:
                    stalled = 0 if len(existing) > confirmed else stalled + 1
                    renewal += 1
                    continue
                if set(existing) != numbers or meter.acked != size:
                    raise ValueError("Multipart upload is incomplete")
                return dict(upload_id=uid, object_key=obj, storage_target=upload["target"],
                            parts=[existing[n] for n in sorted(existing)], size_bytes=size, sha256=sha256,
                            mime_type=mime_type, filename=filename, upload_authorization_expires_at=expiry)
            raise RetryBudgetExhausted("Upload authorization refresh budget exhausted")

        return await guarded(run(), live)

    async def _put(self, item, path, offset, size, n, sent, meter, live, expiry):
        url, headers = signed_url(item, self.coordinator.base_url, size, self.mock_mode)

        async def body():
            current = 0
            with path.open("rb") as f:
                f.seek(offset)
                while current < size:
                    if not live():
                        raise asyncio.CancelledError()
                    chunk = await disk_call(f.read, min(256*1024, size-current))
                    if not chunk:
                        raise OSError("Output truncated during upload")
                    yield chunk
                    current += len(chunk)
                    meter.count(len(chunk))
                    previous = sent.get(n, 0)
                    if current > previous:
                        sent[n] = current
                        meter.update(meter.done + current-previous, meter.total)

        for trial in range(4):
            if not live():
                raise asyncio.CancelledError()
            if expiry and time.time() >= expiry:
                raise _Refresh()
            response = None
            try:
                response = await self.client.put(url, content=body(), headers=headers, follow_redirects=False)
                if response.is_success:
                    etag = response.headers.get("etag")
                    if not etag or sent.get(n) != size:
                        raise ValueError("Missing part acknowledgement or incomplete PUT")
                    return etag
                if response.status_code in (401,403):
                    raise _Refresh()
                if response.status_code not in {408,425,429,500,502,503,504}:
                    raise ValueError(f"Storage rejected part {n} with HTTP {response.status_code}")
            except httpx.TransportError:
                pass
            if trial < 3:
                meter.retries += 1
                await asyncio.sleep(retry_delay(response, trial))
        raise RetryBudgetExhausted(f"Upload retry budget exhausted for part {n}")


def signed_url(item: dict, base_url: str, size: int, mock_mode: bool = False):
    url = str(item.get("url") or "")
    if url.startswith("/") and not url.startswith("//"):
        url = urljoin(base_url.rstrip("/") + "/", url)
    parsed = urlsplit(url)
    local = mock_mode and parsed.scheme == "http" and parsed.hostname in {"mock", "127.0.0.1", "localhost"}
    if not parsed.hostname or parsed.username is not None or (parsed.scheme != "https" and not local):
        raise ValueError("Signed upload URL must use HTTPS")
    headers = httpx.Headers(item.get("headers") or {})
    if int(headers.get("Content-Length", size)) != size or "Transfer-Encoding" in headers:
        raise ValueError("Signed part length mismatch")
    headers["Content-Length"] = str(size)
    return url, headers


async def put_part(client: httpx.AsyncClient, url: str, headers, piece: bytes, live, sending):
    """Send one in-memory part. Returns the response, and its ETag once storage accepts it."""
    async def body():
        # Small writes keep the socket timeout a measure of progress, not of part size.
        view = memoryview(piece)
        for start in range(0, len(piece), 256 * 1024):
            if not live():
                raise asyncio.CancelledError()
            chunk = bytes(view[start:start + 256 * 1024])
            yield chunk
            sending(start + len(chunk))

    try:
        response = await client.put(url, content=body(), headers=headers, follow_redirects=False)
    except httpx.TransportError:
        return None, None
    if not response.is_success:
        return response, None
    if not response.headers.get("etag"):
        raise ValueError("Storage did not acknowledge the part")
    return response, response.headers["etag"]


def sha256_file(path: Path, cancelled: Callable[[], bool] | None = None) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            if cancelled and cancelled():
                raise asyncio.CancelledError()
            chunk = handle.read(4 * 1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def detect_mime(path: Path, is_mp4: bool = False) -> str:
    if is_mp4:
        return "video/mp4"
    return mimetypes.guess_type(path.name)[0] or "application/octet-stream"
