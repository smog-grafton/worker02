"""Per-attempt, in-memory transfer instrumentation and cancellation."""
from __future__ import annotations

import asyncio
import time
from collections import deque
from contextlib import asynccontextmanager
from email.utils import parsedate_to_datetime


class RetryBudgetExhausted(RuntimeError):
    """Transient faults outlasted a transfer's own retries. The job is still retryable."""


def retry_delay(response, count):
    header = response.headers.get("retry-after", "") if response is not None else ""
    if header:
        try:
            wait = float(header) if header.isdigit() else parsedate_to_datetime(header).timestamp() - time.time()
            if wait > 120:
                raise RuntimeError("Provider requested a wait beyond the transfer retry budget")
            return max(0, wait)
        except (ValueError, TypeError, OverflowError):
            pass
    return min(8, 0.5 * 2 ** count)


async def guarded(operation, lease_ok):
    """Fence even a stalled socket. No child may keep writing after return."""
    task = asyncio.create_task(operation)
    try:
        while lease_ok():
            done, _ = await asyncio.wait([task], timeout=0.2)
            if done and lease_ok():
                return task.result()
        raise asyncio.CancelledError()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def together(*operations):
    tasks = [asyncio.create_task(op) for op in operations]
    try:
        return await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def disk_call(fn, *args):
    # Never close or promote a file while a thread is still using it.
    pending = asyncio.create_task(asyncio.to_thread(fn, *args))
    try:
        return await asyncio.shield(pending)
    except asyncio.CancelledError:
        await pending
        raise


class Transfer:
    def __init__(self, route, total=0):
        self.route = route
        self.total = total
        self.original = self.done = self.wire = self.acked = 0
        self.received = None  # Set by one-pass streams, which read and send at once.
        self.start = self.last = time.perf_counter()
        self.first = None
        self.streams = self.retries = self.peak = 0
        self.wait = self.writes = self.max_write = self.gap = self.api = 0.0
        self.samples = deque([(self.start, 0)], maxlen=120)
        self.end = None

    def resume(self, offset):
        self.original = self.done = offset
        self.samples.clear()
        self.samples.append((time.perf_counter(), offset))

    def count(self, size):
        if size:
            now = time.perf_counter()
            self.first = self.first or now
            self.gap = max(self.gap, now - self.last)
            self.last = now
            self.wire += size

    def update(self, current, total):
        self.done, self.total = current, total
        now = time.perf_counter()
        if now - self.samples[-1][0] >= .2:
            self.samples.append((now, current))
        while len(self.samples) > 1 and now - self.samples[1][0] > 8:
            self.samples.popleft()

    @asynccontextmanager
    async def lane(self, limiter):
        before = time.perf_counter()
        async with limiter.slot():
            self.wait += time.perf_counter() - before
            self.streams += 1
            self.peak = max(self.peak, self.streams)
            try:
                yield
            finally:
                self.streams -= 1

    async def write(self, handle, chunk):
        before = time.perf_counter()
        if await disk_call(handle.write, chunk) != len(chunk):
            raise OSError("Incomplete local write")
        elapsed = time.perf_counter() - before
        self.writes += elapsed
        self.max_write = max(self.max_write, elapsed)

    def snapshot(self):
        now = self.end or time.perf_counter()
        since, base = self.samples[0]
        gap = now - self.last
        rate = max(0, self.done - base) / max(.001, now - since) if gap < 5 else 0
        return dict(route=self.route, bytes_total=self.total, useful_bytes=self.done,
                    received_bytes=self.received, network_bytes=self.wire, acknowledged_bytes=self.acked, resumed_bytes=self.original,
                    bytes_per_second=round(rate), streams=self.streams, peak_streams=self.peak,
                    retries=self.retries, idle_seconds=round(gap, 1),
                    elapsed_seconds=round(now - self.start, 3),
                    first_data_seconds=round(self.first - self.start, 3) if self.first else None,
                    longest_gap_seconds=round(max(gap, self.gap), 3),
                    lane_wait_seconds=round(self.wait, 3), write_seconds=round(self.writes, 3),
                    max_write_ms=round(self.max_write * 1000, 2), progress_api_seconds=round(self.api, 3),
                    average_MBps=round(max(0, self.done-self.original)/max(.001, now-self.start)/1e6, 4))
