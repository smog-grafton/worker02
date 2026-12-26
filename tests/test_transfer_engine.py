"""Isolated HTTP transport. No socket, production service, or session is used."""
import asyncio
import hashlib
import json
import os
import re
import tempfile
import time
import tracemalloc
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from app.localtyde.acquisition import SourceAcquirer
from app.localtyde.localtyde_ranges import RelayDownloader
from app.localtyde.settings import LocalTydeSettings
from app.localtyde.transfers import RetryBudgetExhausted, Transfer
from app.localtyde.uploader import PresignedMultipartUploader, sha256_file
from app.localtyde.worker import LocalTydeWorker

M = 1048576
CHUNK = 256*1024
SECRET = "fixture-secret-never-log"


def data(offset, size):
    return hashlib.shake_128(str(offset).encode()).digest(size)


def make_job(length):
    return dict(job_id="job", attempt_id="attempt", lease_id="lease", worker_id="local",
                lease_expires_at=time.time()+600, storage={"target":"bucket"},
                source=dict(type="telegram", url="https://t.me/c/123/45",
                            download_url="https://fixture/media/attempt?signature="+SECRET,
                            size_bytes=length, file_name="fixture.mp4"), checkpoint={})


class Stream(httpx.AsyncByteStream):
    def __init__(self, fixture, start, end):
        self.origin, self.start, self.end = fixture, start, end

    async def __aiter__(self):
        f = self.origin
        if f.fault == "hang":
            await asyncio.sleep(60)
        for i in range(self.start, self.end, CHUNK):
            if f.fault == "interrupt" and i == CHUNK:
                f.fault = ""
                raise httpx.ReadError("fixture interruption")
            chunk = data(i, min(CHUNK, self.end-i))
            await f.wait(len(chunk))
            yield chunk


class Fixture(httpx.AsyncBaseTransport):
    worker_id = "local"
    base_url = "https://fixture"

    def __init__(self, size, fault="", limit=0, per_lane=0, latency=0):
        self.size, self.fault = size, fault
        self.limit, self.per_lane, self.latency = limit, per_lane, latency
        self.next = 0
        self.intents = 0
        self.parts, self.calls, self.order = {}, [], []

    async def wait(self, n):
        if self.limit:
            now = time.perf_counter()
            self.next = max(now, self.next) + n/self.limit
            await asyncio.sleep(max(n/self.per_lane, self.next-now))

    async def upload_intent(self, job_id, payload, **kw):
        self.intents += 1
        uid = "new" if self.fault == "replace" and self.intents > 1 else "old"
        self.part = payload["part_size_bytes"]
        parts = [{"url":f"https://fixture/{uid}/{i}?sig={SECRET}", "part_number":i,
                  "headers":{"x-signed":"yes"}} for i in range(1, (self.size+self.part-1)//self.part+1)]
        if self.fault == "missing":
            parts.pop()
        if self.fault == "duplicate":
            parts.append(parts[0])
        return {"upload":{"target":"bucket","upload_id":uid, "object_key":"attempt/media",
                          "part_size_bytes":self.part,"parts":parts,"expires_at":time.time()+600}}

    async def handle_async_request(self, request):
        assert "authorization" not in request.headers
        if self.latency:
            await asyncio.sleep(self.latency)
        if request.method == "PUT":
            _, uid, num = request.url.path.split("/")
            n = int(num)
            self.calls.append((uid,n))
            if self.fault in {"expire","replace"} and self.intents == 1 and n == 2:
                return httpx.Response(403)
            if self.fault == "slow" and n == 1:
                await asyncio.sleep(.18)
            assert request.headers["x-signed"] == "yes"
            digest = hashlib.sha256()
            seen = 0
            async for chunk in request.stream:
                await self.wait(len(chunk))
                digest.update(chunk)
                seen += len(chunk)
            assert seen == int(request.headers["content-length"])
            if self.fault == "retry" and n == 1:
                self.fault = ""
                return httpx.Response(503, headers={"Retry-After":"0"})
            self.parts[uid,n] = digest.hexdigest()
            self.order.append(n)
            return httpx.Response(200, headers={"ETag":f'"part-{n}"'})
        span = request.headers.get("range")
        self.calls.append(span)
        if self.fault == "reject":
            return httpx.Response(403)
        if self.fault == "redirect":
            return httpx.Response(302, headers={"Location":"https://elsewhere.invalid"})
        start, end = 0, self.size
        h = {"ETag":'"v1"', "Content-Type":"video/mp4"}
        code = 200
        if span and self.fault != "ignore":
            start, last = map(int, re.findall(r"\d+", span))
            end = last+1
            code = 206
            h["Content-Range"] = f"bytes {start}-{last}/{self.size}"
            if self.fault == "wrong":
                h["Content-Range"] = "bytes 1-2/3"
            if self.fault == "changed" and start:
                h["ETag"] = '"v2"'
            if self.fault == "weak":
                h["ETag"] = 'W/"v1"'
        if self.fault == "encoding":
            h["Content-Encoding"] = "gzip"
        h["Content-Length"] = str(end-start)
        return httpx.Response(code, headers=h, stream=Stream(self,start,end))


async def noop(*args):
    pass


def settings(root, mode="dual", part=1):
    return replace(LocalTydeSettings.load(), home=root, work_dir=root, state_db=root/"lab.sqlite",
                   coordinator_url="https://fixture", worker_token="fake", transfer_mode=mode,
                   max_downloads=2, range_size_mb=part, disk_reserve_mb=0)


async def download(root, f, mode="dual", part=1, job=None, cancel=lambda:False):
    acquirer = SourceAcquirer(settings(root,mode,part))
    job = job or make_job(f.size)
    async with httpx.AsyncClient(transport=f) as client:
        acquirer.relay = RelayDownloader(acquirer.settings, acquirer.lanes, client=client)
        meter = Transfer("test")
        await acquirer.download(job, root/"out", noop, cancel, f.size, report=meter)
        meter.end = time.perf_counter()
        assert meter.done == f.size and meter.peak <= 2
        return meter.snapshot()


def generate(path, length):
    with path.open("wb") as file:
        for i in range(0,length,CHUNK):
            file.write(data(i,min(CHUNK,length-i)))
    return sha256_file(path)


async def upload(root, f, lanes=2, part=5):
    source = root/"src"
    digest = sha256_file(source)
    job = make_job(f.size)
    async with httpx.AsyncClient(transport=f) as client:
        u = PresignedMultipartUploader(f, client=client, lanes=lanes, part_size_mb=part)
        meter = Transfer("PUT", f.size)
        result = await u.upload(job=job,path=source,filename="demo.mp4",mime_type="video/mp4",
                                sha256=digest,completed_parts=[],checkpoint=noop,progress=noop,
                                cancelled=lambda:False,report=meter)
        meter.end = time.perf_counter()
    assert meter.done == meter.acked == f.size and meter.peak <= lanes
    with source.open("rb") as stream:
        for n,row in enumerate(result["parts"],1):
            assert row["part_number"] == n and row["etag"] == f'"part-{n}"'
            check = hashlib.sha256()
            remaining = row["size_bytes"]
            while remaining:
                chunk = stream.read(min(CHUNK, remaining))
                assert chunk
                check.update(chunk)
                remaining -= len(chunk)
            assert f.parts[result["upload_id"],n] == check.hexdigest()
        assert not stream.read(1)
    return meter.snapshot()


@pytest.mark.parametrize("fault", ["", "ignore", "weak", "interrupt"])
def test_stream(tmp_path, fault):
    f = Fixture(4*M+37, fault)
    stats = asyncio.run(download(tmp_path,f))
    assert sha256_file(tmp_path/"out") == generate(tmp_path/"src",f.size)
    if fault == "interrupt":
        assert stats["retries"] == 1 and f.calls[1].startswith("bytes=262144-")
    if fault in {"weak","ignore"}:
        assert f.calls[-1] is None


@pytest.mark.parametrize("fault", ["reject","changed","wrong","redirect","encoding","scope","origin"])
def test_refuse(tmp_path, fault):
    f = Fixture(4*M,fault)
    j = make_job(f.size)
    if fault in {"scope","origin"}:
        j["source"]["download_url"] = j["source"]["download_url"].replace(
            "attempt" if fault=="scope" else "fixture","wrong")
    with pytest.raises(ValueError):
        asyncio.run(download(tmp_path,f,job=j))
    assert not list(tmp_path.glob("*.part")) and not (tmp_path/"out").exists()


@pytest.mark.parametrize("expired",[True,False])
def test_fence_stalled_read(tmp_path, expired):
    async def run():
        f = Fixture(5*M,"hang")
        job = make_job(f.size)
        flag = asyncio.Event()
        if expired:
            job["lease_expires_at"] = time.time()+.1
        else:
            asyncio.get_running_loop().call_later(.1,flag.set)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(download(tmp_path,f,job=job,cancel=flag.is_set), 2)
        assert not list(tmp_path.glob("*.part"))
    asyncio.run(run())


@pytest.mark.parametrize("fault", ["expire","replace","slow","retry","missing","duplicate"])
def test_multipart(tmp_path, fault):
    f = Fixture(12*M+7, fault)
    generate(tmp_path/"src",f.size)
    if fault in {"missing","duplicate"}:
        with pytest.raises(ValueError):
            asyncio.run(upload(tmp_path, f))
        return
    stats = asyncio.run(upload(tmp_path,f,lanes=2 if fault=="slow" else 1))
    if fault == "slow":
        assert f.order[0] == 2
    if fault == "replace":
        assert ("new",1) in f.calls
    if fault == "expire":
        assert f.calls.count(("old",1)) == 1
    if fault == "retry":
        assert stats["network_bytes"] == f.size+5*M


@pytest.mark.parametrize("progressing", [True, False])
def test_large_upload_outlives_many_short_authorizations(tmp_path, progressing):
    """TeleTyde signs for two minutes at most, so long uploads renew many times."""
    class Short(Fixture):
        async def upload_intent(self, job_id, payload, **kw):
            result = await super().upload_intent(job_id, payload, **kw)
            # Long enough to start one part and then expire before the next.
            result["upload"]["expires_at"] = time.time() + (2.05 if progressing else 1)
            return result

    f = Short(8*5*M, latency=.1)
    generate(tmp_path/"src", f.size)
    if progressing:
        asyncio.run(upload(tmp_path, f, lanes=1))
        assert f.intents >= 8 and len(f.calls) == 8
    else:
        with pytest.raises(RetryBudgetExhausted):
            asyncio.run(upload(tmp_path, f, lanes=1))
        assert f.intents == 5


def test_progress_delay_and_lost_receipt(tmp_path):
    class Control:
        sequences = []
        receipts = []

        async def progress(self, job_id, p):
            self.sequences.append((p["sequence"],p["stage"]))
            await asyncio.sleep(.15)

        async def complete(self, job_id, payload):
            self.receipts.append(json.dumps(payload))
            if len(self.receipts) == 1:
                raise TimeoutError()
            return dict(acknowledged=True,status="COMPLETED",storage_verified=True,
                        job_id=job_id,attempt_id="attempt",verified_sha256="hash")

    async def run():
        ctrl = Control()
        worker = LocalTydeWorker(settings(tmp_path),coordinator=ctrl,hardware={"mock":True})
        worker._connected = True
        job = make_job(5*M)
        worker.state.record_claim(job, "local")
        async with worker._transfer(job, "DOWNLOADING", worker._download_sem, asyncio.Event()) as t:
            for i in range(20):
                t.count(CHUNK)
                t.update((i+1)*CHUNK, 5*M)
            assert t.done == 5*M and len(ctrl.sequences) == 1
        await worker._set_stage(job,"INSPECTING",0,{})
        assert ctrl.sequences == [(1,"DOWNLOADING"),(2,"DOWNLOADING"),(3,"INSPECTING")]
        payload = dict(sha256="hash",completed_at=datetime.now(timezone.utc).isoformat())
        worker.state.enqueue_completion("job","attempt","lease",payload)
        assert isinstance(await worker._send_completion("attempt"), TimeoutError)
        assert worker.state.pending_completion_count() == 1
        assert await worker._send_completion("attempt") is None
        assert worker.state.pending_completion_count() == 0
        assert ctrl.receipts[0] == ctrl.receipts[1]
    asyncio.run(run())


def test_direct_pipeline(tmp_path,monkeypatch):
    import telethon
    from types import SimpleNamespace
    class Client:
        active = peak = 0
        def is_connected(self):
            return True
        async def get_entity(self, ref):
            return ref
        async def get_messages(self, entity, ids):
            return SimpleNamespace(file=SimpleNamespace(size=length,name="sample",mime_type="video/mp4"),
                                   media=True,document=SimpleNamespace(id=5))
        def iter_download(self, loc, **kwargs):
            assert kwargs["request_size"] == M//2
            pos = kwargs["offset"]
            class Iterator:
                def __aiter__(self):
                    return self
                async def __anext__(self):
                    Client.active += 1
                    Client.peak = max(Client.active,Client.peak)
                    await asyncio.sleep(.015)
                    Client.active -= 1
                    return data(pos,min(length-pos,M//2))
                async def close(self):
                    pass
            return Iterator()
        async def disconnect(self):
            pass
    monkeypatch.setattr(telethon.utils,"get_input_location",lambda _: (1, True))
    length = 12*M+23
    async def run():
        job = make_job(length)
        job["source"].pop("download_url")
        acq = SourceAcquirer(settings(tmp_path,"auto"))
        acq._tg = Client()
        t = Transfer("telegram")
        try:
            await acq.download(job,tmp_path/"out",noop,lambda:False,length,report=t)
            assert Client.peak == 2 and t.done == length
            with (tmp_path/"out").open("rb") as f:
                for pos in range(0,length,M//2):
                    assert f.read(M//2) == data(pos,min(length-pos,M//2))
        finally:
            await acq.aclose()
    asyncio.run(run())


def test_no_signed_query_in_logs(tmp_path,caplog):
    import logging
    from app.localtyde.cli import configure_logging
    caplog.set_level(logging.INFO)
    configure_logging()
    asyncio.run(download(tmp_path,Fixture(4*M)))
    assert SECRET not in caplog.text
