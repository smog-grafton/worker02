"""Attempt-scoped HTTPS streaming with optional validated parallel ranges."""
from __future__ import annotations

import asyncio
import os
import re
import shutil
import time
from urllib.parse import urlsplit

import httpx

from app.localtyde.transfers import RetryBudgetExhausted, Transfer, disk_call, guarded, retry_delay, together
from app.remote_url import RemoteUrlClient


class _SingleStream(Exception):
    pass


def strong_etag(value):
    return value if value and re.fullmatch(r'"[^"\s]+"', value) else None


def validate_relay(job, coordinator):
    url = job["source"]["download_url"]
    p, origin = urlsplit(url), urlsplit(coordinator)
    if (p.scheme != "https" or origin.scheme != "https" or not origin.hostname
            or (p.hostname, p.port or 443) != (origin.hostname, origin.port or 443)
            or p.username is not None or p.fragment or "\\" in url
            or str(job["attempt_id"]) not in p.path.split("/")
            or any(x in {".", ".."} or "%" in x for x in p.path.split("/"))
            or not p.query or not job.get("lease_id")):
        raise ValueError("Relay URL is outside this HTTPS coordinator or attempt")
    return url


class RelayDownloader:
    def __init__(self, settings, lanes, client=None):
        self.settings, self.lanes = settings, lanes
        self.part = settings.range_size_mb * 1048576
        self.client = client or httpx.AsyncClient(timeout=httpx.Timeout(60, connect=15),
                                                  follow_redirects=False)
        self.owned = client is None

    async def aclose(self):
        if self.owned:
            await self.client.aclose()

    async def download(self, job, target, max_bytes, lease_ok, report, *, remote=None, probe=None):
        src = job["source"]
        url = probe.final_url if probe else validate_relay(job, self.settings.coordinator_url)
        total = int(probe.content_length if probe else src.get("size_bytes") or 0)
        if not 0 < total <= max_bytes:
            raise ValueError("Invalid or excessive claimed source length")
        report.total = total
        mode = self.settings.transfer_mode
        temp = target.with_suffix(".ranges.part")
        validator = strong_etag(probe.etag) if probe else None
        if remote and not validator:
            raise ValueError("Remote ranges require a strong ETag")
        ranges = mode in {"dual", "auto"} and total >= self.part * 2 and self.lanes.limit > 1
        retries_left = 6

        async def read(start, end, ranged):
            nonlocal validator, retries_left
            pos = start
            for trial in range(4):
                if not lease_ok():
                    raise asyncio.CancelledError()
                response = None
                headers = {"Accept-Encoding": "identity"}
                if ranged:
                    headers["Range"] = f"bytes={pos}-{end-1}"
                if validator:
                    headers["If-Match"] = validator
                try:
                    async with report.lane(self.lanes):
                        if not lease_ok():
                            raise asyncio.CancelledError()
                        if remote:
                            # Never follow a redirect after pinning the inspected final URL.
                            await remote.validate_url(url)
                        req = self.client.build_request("GET", url, headers=headers)
                        req.headers.pop("cookie", None)
                        response = await self.client.send(req, stream=True, follow_redirects=False)
                        try:
                            code = response.status_code
                            h = response.headers
                            if code in {408, 425, 429, 500, 502, 503, 504}:
                                raise httpx.ReadError("Transient download failure")
                            if code not in (200, 206):
                                raise ValueError(f"Download rejected with HTTP {code}")
                            if h.get("content-encoding", "identity").lower() != "identity":
                                raise ValueError("Unexpected HTTP encoding")
                            etag = strong_etag(h.get("etag"))
                            if validator and validator != etag:
                                raise ValueError("Source identity changed or validator disappeared")
                            validator = etag
                            if ranged and code == 200:
                                raise _SingleStream()
                            if ranged:
                                expected = f"bytes {pos}-{end-1}/{total}"
                                if h.get("content-range", "").lower() != expected:
                                    raise ValueError("Incorrect Content-Range")
                                if not validator:
                                    raise _SingleStream()
                            elif code != 200 or "content-range" in h:
                                raise ValueError("Invalid full download response")
                            if "content-length" in h and int(h["content-length"]) != end-pos:
                                raise ValueError("Incorrect response length")
                            with temp.open("r+b", buffering=0) as f:
                                f.seek(pos)
                                async for chunk in response.aiter_raw(256 * 1024):
                                    if not chunk:
                                        continue
                                    report.count(len(chunk))
                                    if not lease_ok():
                                        raise asyncio.CancelledError()
                                    if pos + len(chunk) > end:
                                        raise ValueError("Range exceeded assigned boundaries")
                                    if not pos:
                                        RemoteUrlClient._assert_media_response(
                                            h.get("content-type", "").split(";")[0].lower(), chunk[:4096], url)
                                    if shutil.disk_usage(target.parent).free < self.settings.disk_reserve_mb*1048576 + len(chunk):
                                        raise OSError("Disk reserve reached")
                                    await report.write(f, chunk)
                                    pos += len(chunk)
                                    report.update(report.done + len(chunk), total)
                                if pos != end:
                                    raise httpx.ReadError("Early end of download")
                            return
                        finally:
                            await response.aclose()
                except httpx.TransportError:
                    if trial >= 3 or retries_left <= 0 or pos == end:
                        raise RetryBudgetExhausted(
                            f"Download retry budget exhausted: {report.route} stopped responding "
                            f"after {report.done} of {total} bytes") from None
                    retries_left -= 1
                    report.retries += 1
                    if pos > start and not ranged:
                        if validator:
                            ranged = True
                        else:
                            report.resume(0)
                            pos = 0
                    await asyncio.sleep(retry_delay(response, trial))

        async def run():
            temp.parent.mkdir(parents=True, exist_ok=True)
            with temp.open("wb"):
                pass
            if ranges:
                try:
                    begin = time.perf_counter()
                    await read(0, self.part, True)
                    solo = self.part / (time.perf_counter() - begin)
                    offset = self.part
                    parallel = True
                    while offset < total:
                        count = 2 if parallel else 1
                        spans = [(i, min(total, i+self.part)) for i in
                                 range(offset, min(total, offset+count*self.part), self.part)]
                        begin = time.perf_counter()
                        await together(*(read(a, b, True) for a, b in spans))
                        rate = (spans[-1][1] - offset) / (time.perf_counter() - begin)
                        if mode == "auto" and (rate < solo*1.1 or report.retries):
                            parallel = False
                        offset = spans[-1][1]
                except _SingleStream:
                    report.resume(0)
                    with temp.open("wb"):
                        pass
                    await read(0, total, False)
            else:
                await read(0, total, False)
            if report.done != total or temp.stat().st_size != total:
                raise ValueError("Incomplete download")
            with temp.open("r+b") as f:
                await disk_call(os.fsync, f.fileno())
            if not lease_ok():
                raise asyncio.CancelledError()
            temp.replace(target)
            return total

        try:
            return await guarded(run(), lease_ok)
        except _SingleStream:
            raise ValueError("Server refused the authorized resume range") from None
        finally:
            temp.unlink(missing_ok=True)
