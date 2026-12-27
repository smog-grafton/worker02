"""Storage migration through a real worker. The origin, storage and coordinator are all local fakes."""
from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import re
import shutil
import subprocess
import tempfile
import time
import tracemalloc
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from app.localtyde import migration
from app.localtyde.mock_coordinator import MockCoordinator
from app.localtyde.protocol import CoordinatorClient
from app.localtyde.state import LocalTydeState
from app.localtyde.worker import LocalTydeWorker
from app.mp4_layout import Mp4Layout, Mp4LayoutError
from app.remote_url import RemoteUrlClient
from test_localtyde_worker import TOKEN, make_settings

MIB = 1024 ** 2
URL = "https://origin.invalid/tenant:nb-nbx/videos/movies/2428/movie.mp4"
pytestmark = pytest.mark.skipif(not shutil.which("ffmpeg"), reason="FFmpeg is required")


@functools.cache
def movie(mib: int = 17, video: bool = True, fast: bool = True, flags: str = "", seconds: float = 3) -> bytes:
    """A real MP4, padded with a legal free box to span several parts."""
    picture = ["-f", "lavfi", "-i", f"testsrc=s=320x180:r=10:d={seconds}", "-c:v", "libx264", "-pix_fmt", "yuv420p"] if video else []
    flags = flags or ("+faststart" if fast else "")
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "movie.mp4"
        subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", f"sine=d={seconds}", *picture, "-c:a", "aac",
                        *(["-movflags", flags] if flags else []), str(path)], check=True)
        data = path.read_bytes()
    pad = mib * MIB
    noise = hashlib.shake_128(b"padding").digest(pad - 8)
    return data + pad.to_bytes(4, "big") + b"free" + noise


class Origin(httpx.AsyncBaseTransport):
    def __init__(self, body):
        self.body, self.etag = body, '"v1"'
        self.requests, self.break_after, self.breaks, self.pace = [], None, 0, 0

    async def handle_async_request(self, request):
        assert "authorization" not in request.headers
        span = re.fullmatch(r"bytes=(\d+)-(\d*)", request.headers.get("range", ""))
        start = int(span[1]) if span else 0
        end = min(len(self.body), int(span[2]) + 1 if span and span[2] else len(self.body))
        self.requests.append((request.method, start, end))
        headers = {"ETag": self.etag, "Content-Type": "video/mp4", "Content-Length": str(end - start), "Accept-Ranges": "bytes"}
        if span:
            headers["Content-Range"] = f"bytes {start}-{end - 1}/{len(self.body)}"
        return httpx.Response(206 if span else 200, headers=headers,
                              stream=self.Stream(self, start, end if request.method == "GET" else start))

    class Stream(httpx.AsyncByteStream):
        def __init__(self, origin, start, end):
            self.origin, self.start, self.end = origin, start, end

        async def __aiter__(self):
            sent = 0
            for at in range(self.start, self.end, MIB):
                if self.origin.break_after is not None and self.origin.breaks and sent >= self.origin.break_after:
                    self.origin.breaks -= 1
                    raise httpx.ReadError("origin dropped the connection")
                if self.origin.pace:
                    await asyncio.sleep(self.origin.pace)
                piece = self.origin.body[at:min(self.end, at + MIB)]
                sent += len(piece)
                yield piece


class Rig:
    def __init__(self, tmp_path, body=None, **settings):
        self.tmp_path = tmp_path
        self.origin = Origin(movie() if body is None else body)
        self.coordinator = MockCoordinator(tmp_path / "objects", token=TOKEN)
        self.puts, self.put_status, self.put_pace, self.stages = [], [], 0, []
        self.settings = replace(make_settings(tmp_path), **{**dict(
            poll_interval_seconds=0.05, heartbeat_seconds=0.2, accept_jobs=True, disk_reserve_mb=0, memory_reserve_mb=0,
            migration_enabled=True, migration_slots=2, ordinary_slots=1, part_size_mb=5, max_gpu_jobs=0,
            video_encoder="cpu", drain_seconds=1), **settings})
        self.worker = self.start_worker()

    def start_worker(self):
        rig, inner = self, httpx.ASGITransport(app=self.coordinator.app)

        class Link(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                if request.method == "PUT":
                    await asyncio.sleep(rig.put_pace)
                    status = rig.put_status.pop(0) if rig.put_status else None
                    if status:
                        return httpx.Response(status, headers={"Retry-After": "0"})
                    rig.puts.append(int(request.url.path.rsplit("/", 1)[1]))
                if request.url.path.endswith("/progress"):
                    rig.stages.append(json.loads(await request.aread())["stage"])
                return await inner.handle_async_request(request)

        def source():
            client = RemoteUrlClient(SimpleNamespace(telescope_remote_chunk_size=MIB))
            client.client = httpx.AsyncClient(transport=rig.origin)

            async def public(host):
                assert host == "origin.invalid"
            client._assert_public_host = public
            return client

        self.client = httpx.AsyncClient(transport=Link(), base_url="http://mock")
        return LocalTydeWorker(self.settings, state=LocalTydeState(self.settings.state_db), mock_mode=True,
                               coordinator=CoordinatorClient("http://mock", "test-worker", TOKEN, client=self.client),
                               transfer_client=self.client, source_client=source, hardware={"nvenc": {"available": False}})

    def enqueue(self, **options):
        return self.coordinator.enqueue_migration(URL, len(self.origin.body), **options)

    async def until(self, condition, seconds=20):
        deadline = time.monotonic() + seconds
        while not condition():
            assert time.monotonic() < deadline, [(r["status"], r["last_error"]) for r in self.worker.state.recent_jobs()]
            await asyncio.sleep(0.01)

    def finished(self, count=1):
        rows = self.worker.state.recent_jobs()
        return len(rows) >= count and all(row["status"] in {"COMPLETED", "FAILED"} for row in rows)

    def run(self, scenario, **stop):
        async def main():
            task = asyncio.create_task(self.worker.run())
            try:
                await scenario()
            finally:
                await self.worker.stop(**stop)
                await task
                await self.client.aclose()
        asyncio.run(main())

    def stored(self, job_id):
        return Path(self.coordinator.jobs[job_id]["object_path"]).read_bytes()


@pytest.fixture(autouse=True)
def fast_retries(monkeypatch):
    monkeypatch.setattr("app.localtyde.migration.retry_delay", lambda *_: 0)


def test_one_pass_copy_is_byte_identical_and_never_staged(tmp_path, monkeypatch):
    for name in ("_process_media", "_prepare_original"):
        monkeypatch.setattr(LocalTydeWorker, name, None)
    rig = Rig(tmp_path)
    job_id = rig.enqueue(etag='"v1"', title="A Reviewed Movie")
    seen = {}

    async def scenario():
        await rig.until(lambda: rig.worker.state.active_executions())
        seen.update(rig.worker.status())
        await rig.until(rig.finished)
        seen["largest"] = max((p.stat().st_blocks * 512 for p in rig.settings.work_dir.rglob("*") if p.is_file()), default=0)
    rig.run(scenario)
    job = rig.coordinator.jobs[job_id]
    assert job["status"] == "COMPLETED" and rig.stored(job_id) == rig.origin.body
    assert [r for r in rig.origin.requests if r[0] == "GET" and r[2] - r[1] > MIB] == [("GET", 0, len(rig.origin.body))]
    assert sorted(rig.puts) == [1, 2, 3, 4]
    done = job["completion"]
    assert done["sha256"] == hashlib.sha256(rig.origin.body).hexdigest()
    assert done["processing_result"]["delivery_path"] == "streamed"
    assert done["output_metadata"] | {"width": 320, "height": 180, "fast_start": True, "video_codec": "h264"} == done["output_metadata"]
    assert set(done["durations"]) >= {"download_seconds", "processing_seconds", "upload_seconds", "total_seconds"}
    assert "PROCESSING" not in rig.stages and rig.stages.index("UPLOADING") < rig.stages.index("VALIDATING")
    assert seen["jobs"][0]["title"] == "A Reviewed Movie" and seen["jobs"][0]["kind"] == "migration"
    assert not list(rig.settings.work_dir.iterdir())
    view = rig.worker.inspect(job_id)["attempts"][0]
    assert view["route"] == "streamed" and view["sha256"] == done["sha256"] and view["percent"] == 100
    assert URL not in json.dumps(view) and "mock-storage" not in json.dumps(view)


@pytest.mark.parametrize("case", ["html", "truncated", "cut_padding", "audio_only", "changed_size", "changed_etag", "not_mp4"])
def test_unusable_originals_are_refused_before_completion(tmp_path, case):
    good = movie()
    body = {"html": b"<!doctype html>" + bytes(6 * MIB), "truncated": late_index(6)[:-1000], "cut_padding": good[:-MIB], "audio_only": movie(6, video=False),
            "not_mp4": b"\x1aE\xdf\xa3" + bytes(6 * MIB)}.get(case, good)
    rig = Rig(tmp_path, body)
    job_id = rig.coordinator.enqueue_migration(URL, len(body) + (case == "changed_size"), etag='"old"' if case == "changed_etag" else None,
                                               policy=None if case == "cut_padding" else "relaxed")

    async def scenario():
        await rig.until(rig.finished)
    rig.run(scenario)
    job = rig.coordinator.jobs[job_id]
    assert job["status"] == "FAILED" and job["completion"] is None and job["error"]["retryable"] is False
    if case.startswith("changed") or case == "html":
        assert not rig.puts


def late_index(mib: int) -> bytes:
    """A film whose index really is at the far end, behind more data than the first sample holds."""
    data = movie(6, fast=False)
    index = data.index(b"moov") - 4
    size = int.from_bytes(data[index:index + 4], "big")
    padding = (mib * MIB).to_bytes(4, "big") + b"free" + hashlib.shake_128(b"gap").digest(mib * MIB - 8)
    return data[:index] + padding + data[index:index + size]


@pytest.mark.parametrize("route", ["streamed", "staged"])
@pytest.mark.parametrize("case, strict_accepts", [("late_index", True), ("half_a_second", False), ("junk_at_the_end", False), ("fragmented", True)])
def test_relaxed_policy_copies_every_playable_file(tmp_path, monkeypatch, case, strict_accepts, route):
    body = {"late_index": lambda: late_index(12), "half_a_second": lambda: movie(6, seconds=.5),
            "junk_at_the_end": lambda: movie(6) + b"notes left by a tool",
            "fragmented": lambda: movie(6, flags="+frag_keyframe+empty_moov+default_base_moof")}[case]()
    for policy, accepted in (("relaxed", True), (None, strict_accepts)):
        rig = Rig(tmp_path / str(policy), body, transfer_mode="single")
        if route == "staged":
            capabilities = rig.worker._capabilities

            def without_streaming(capabilities=capabilities):
                data = capabilities()
                data["storage_migration"]["streaming"] = False
                return data
            monkeypatch.setattr(rig.worker, "_capabilities", without_streaming)
            monkeypatch.setattr("app.localtyde.acquisition.RemoteUrlClient", lambda _settings, rig=rig: rig.worker._source_client())
        job_id = rig.enqueue(policy=policy)

        async def scenario():
            await rig.until(rig.finished)
        rig.run(scenario)
        job = rig.coordinator.jobs[job_id]
        assert job["status"] == ("COMPLETED" if accepted else "FAILED"), rig.worker.state.failed_jobs()
        if accepted:
            assert rig.stored(job_id) == body
            done = job["completion"]
            assert "PROCESSING" not in rig.stages and done["encoder_used"] is None
            assert done["processing_result"]["delivery_path"] == route
            assert done["output_metadata"]["fast_start"] is (case != "late_index")


def test_dropped_origin_and_expired_signatures_resume_in_the_same_pass(tmp_path, monkeypatch):
    real = asyncio.sleep
    monkeypatch.setattr("app.localtyde.migration.asyncio.sleep", lambda seconds: real(min(seconds, .01)))
    rig = Rig(tmp_path)
    rig.origin.break_after, rig.origin.breaks, rig.put_status = 7 * MIB, 2, [403, 503]
    job_id = rig.enqueue()

    async def scenario():
        await rig.until(rig.finished)
    rig.run(scenario)
    assert rig.stored(job_id) == rig.origin.body
    offsets = [r[1] for r in rig.origin.requests if r[0] == "GET" and r[2] - r[1] > MIB]
    assert offsets[0] == 0 and offsets[1] >= 6 * MIB
    assert rig.coordinator.jobs[job_id]["attempts"] == 1


def test_original_replaced_during_a_retry_is_never_mixed(tmp_path, monkeypatch):
    real = asyncio.sleep
    rig = Rig(tmp_path)
    rig.origin.break_after, rig.origin.breaks = 7 * MIB, 1

    def pause(seconds):
        if rig.origin.breaks == 0:
            rig.origin.etag = '"v2"'
        return real(min(seconds, .01))
    monkeypatch.setattr("app.localtyde.migration.asyncio.sleep", pause)
    job_id = rig.enqueue()

    async def scenario():
        await rig.until(rig.finished)
    rig.run(scenario)
    assert rig.coordinator.jobs[job_id]["status"] == "FAILED"
    assert "ETag changed" in rig.worker.state.failed_jobs()[0]["last_error"]


def test_redeploy_hands_over_and_resends_only_missing_parts(tmp_path):
    rig = Rig(tmp_path)
    rig.origin.pace = .05
    job_id = rig.enqueue(etag='"v1"')

    async def first():
        await rig.until(lambda: len(rig.puts) >= 2)
    rig.run(first, grace=0)
    row, = rig.worker.state.active_executions()
    before = len(rig.puts)
    assert rig.coordinator.jobs[job_id]["status"] == "UPLOADING"  # Still owned: not released, not failed.
    assert rig.worker.state.get_setting("accept_jobs") is None  # A stop never becomes a pause.

    rig.origin.pace, rig.worker = 0, rig.start_worker()

    async def second():
        await rig.until(rig.finished)
    rig.run(second)
    assert rig.coordinator.jobs[job_id]["attempts"] == 1 and rig.stored(job_id) == rig.origin.body
    kept = {p["part_number"] for p in row["checkpoint"]["completed_parts"]}
    assert kept and not kept & set(rig.puts[before:])


def test_corrupted_local_part_record_is_resent_not_trusted(tmp_path):
    rig = Rig(tmp_path)
    rig.origin.pace = .05
    job_id = rig.enqueue()

    async def first():
        await rig.until(lambda: len(rig.puts) >= 2)
    rig.run(first, grace=0)
    row, = rig.worker.state.active_executions()
    upload = next(iter(rig.coordinator.uploads.values()))
    checkpoint = row["checkpoint"]
    checkpoint["completed_parts"][0]["etag"] = '"0123"'
    upload["parts"][1] = b"other bytes"
    rig.worker.state.update_execution(job_id, row["attempt_id"], checkpoint=checkpoint)
    rig.origin.pace, rig.worker = 0, rig.start_worker()
    before = len(rig.puts)

    async def second():
        await rig.until(rig.finished)
    rig.run(second)
    assert 1 in rig.puts[before:] and rig.stored(job_id) == rig.origin.body


def test_receipt_survives_slow_verification_and_a_restart(tmp_path):
    rig = Rig(tmp_path)
    rig.coordinator.verify_failures = 10 ** 6
    job_id = rig.enqueue()

    async def first():
        await rig.until(lambda: rig.worker.state.pending_completion_count() == 1)
        await asyncio.sleep(.1)
        assert rig.worker._free_slots()["migration"] == 1  # The slot is still held.
    rig.run(first, grace=0)
    rig.coordinator.verify_failures, rig.worker, puts = 0, rig.start_worker(), len(rig.puts)

    async def second():
        await rig.until(rig.finished)
    rig.run(second)
    assert rig.stored(job_id) == rig.origin.body and len(rig.puts) == puts
    assert rig.worker.state.pending_completion_count() == 0


def test_two_slots_plus_an_ordinary_job_run_together_and_no_more(tmp_path):
    rig = Rig(tmp_path)
    rig.origin.pace = .03
    jobs = [rig.enqueue(name=f"movie-{n}.mp4") for n in range(3)]
    peak = []

    async def scenario():
        def watch():
            slots = rig.worker._free_slots()
            peak.append(slots["migrations"])
            return rig.finished(3)
        await rig.until(watch, 40)
    rig.run(scenario)
    assert max(peak) == 2
    assert all(rig.coordinator.jobs[job]["status"] == "COMPLETED" for job in jobs)
    keys = {rig.coordinator.jobs[job]["object_key"] for job in jobs}
    assert len(keys) == 3


def test_staged_fallback_inspects_the_original(tmp_path, monkeypatch):
    """A coordinator that does not offer streaming still gets a verified copy."""
    for name, body, status in (("good", movie(6), "COMPLETED"), ("bad", movie(6, video=False), "FAILED")):
        rig = Rig(tmp_path / name, body, transfer_mode="single")
        capabilities = rig.worker._capabilities

        def without_streaming():
            data = capabilities()
            data["storage_migration"]["streaming"] = False
            return data
        monkeypatch.setattr(rig.worker, "_capabilities", without_streaming)
        monkeypatch.setattr("app.localtyde.acquisition.RemoteUrlClient", lambda _settings, rig=rig: rig.worker._source_client())
        job_id = rig.enqueue()

        async def scenario():
            await rig.until(rig.finished)
        rig.run(scenario)
        job = rig.coordinator.jobs[job_id]
        assert job["status"] == status, rig.worker.state.failed_jobs()
        if status == "COMPLETED":
            assert rig.stored(job_id) == body and not rig.coordinator.stream_requests
            assert job["completion"]["processing_result"]["delivery_path"] == "staged"
            assert job["completion"]["output_metadata"]["fast_start"] is True


def test_lease_loss_stops_the_stream_without_reporting_failure(tmp_path):
    rig = Rig(tmp_path)
    rig.origin.pace = .05
    job_id = rig.enqueue()

    async def scenario():
        await rig.until(lambda: rig.puts)
        rig.coordinator.jobs[job_id]["lease_id"] = "someone-else"
        await rig.until(lambda: rig.worker.state.recent_jobs()[0]["status"] == "STALE")
    rig.run(scenario)
    assert rig.coordinator.jobs[job_id]["completion"] is None and "error" not in rig.coordinator.jobs[job_id]


def test_memory_stays_bounded_on_a_slow_uplink(tmp_path):
    rig = Rig(tmp_path, movie(60))
    rig.put_pace = .05
    rig.enqueue()

    async def scenario():
        tracemalloc.start()
        await rig.until(lambda: len(rig.puts) >= 8, 40)
        transfer = tracemalloc.get_traced_memory()[1]
        held = sum(map(len, next(iter(rig.coordinator.uploads.values()))["parts"].values()))
        tracemalloc.stop()
        # The fake storage keeps its parts in memory too, so only the rest is the worker's.
        assert transfer - held < migration.buffer_bytes(5) + 25 * MIB
        await rig.until(rig.finished, 40)
    rig.run(scenario)


def test_part_size_keeps_large_movies_within_the_part_limit():
    assert migration.part_size(4 * 1024 ** 3, 32 * MIB) == 32 * MIB
    huge = 400 * 1024 ** 3
    assert -(-huge // migration.part_size(huge, 32 * MIB)) <= 9000


def test_layout_reports_a_trailing_index():
    data = movie(6, fast=False)
    layout = Mp4Layout(len(data))
    for at in range(0, len(data), 99991):
        layout.feed(data[at:at + 99991])
    assert layout.finish()["fast_start"] is False
    with pytest.raises(Mp4LayoutError):
        broken = Mp4Layout(len(data) - 5)
        broken.feed(data[:-5])
        broken.finish()
