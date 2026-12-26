from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from app.localtyde.mock_coordinator import MockCoordinator
from app.localtyde.protocol import CoordinatorClient
from app.localtyde.settings import LocalTydeSettings
from app.localtyde.state import LocalTydeState
from app.localtyde.worker import LocalTydeWorker
from app.locking import FileLock


TOKEN = "isolated-test-token"


def make_settings(tmp_path: Path) -> LocalTydeSettings:
    current = LocalTydeSettings.load()
    settings = replace(current, worker_id="test-worker", worker_token=TOKEN,
                       coordinator_url="http://mock", accept_jobs=False, home=tmp_path / "home",
                       state_db=tmp_path / "state.sqlite3", work_dir=tmp_path / "work",
                       session_dir=tmp_path / "sessions", log_dir=tmp_path / "logs")
    settings.prepare_directories()
    return settings


def test_processing_offer_validation_and_unsupported_policy(tmp_path):
    settings = make_settings(tmp_path)
    MockCoordinator(tmp_path / "objects", token=TOKEN)
    worker = LocalTydeWorker(settings, state=LocalTydeState(settings.state_db),
                             coordinator=CoordinatorClient("http://mock", "test-worker", TOKEN),
                             mock_mode=True, hardware={"nvenc": {"available": False}})
    valid = {"protocol_version": 1, "processing_contract_version": 1,
             "processing": {"mode": "720p_compact"}, "source_type": "local_file",
             "source_size_bytes": 1024, "limits": {"max_source_bytes": 2048},
             "storage_target": "mock-r2", "execution_requirements": {}}
    worker._validate_offer(valid)
    invalid_profile = {**valid, "processing": {"mode": "does_not_exist"}}
    with pytest.raises(ValueError):
        worker._validate_offer(invalid_profile)
    invalid_source = {**valid, "source_type": "folder_scan"}
    with pytest.raises(ValueError):
        worker._validate_offer(invalid_source)
    huge_source = {**valid, "source_size_bytes": 4096}
    with pytest.raises(ValueError):
        worker._validate_offer(huge_source)
    # TeleTyde relays Telegram files, so only the direct mode needs a session here.
    worker._validate_offer({**valid, "source_type": "telegram"})
    no_telegram_credentials = replace(settings, tg_api_id=None, tg_api_hash=None, transfer_mode="original")
    telegram_worker = LocalTydeWorker(no_telegram_credentials,
                                      state=LocalTydeState(no_telegram_credentials.state_db),
                                      coordinator=CoordinatorClient("http://mock", "test-worker", TOKEN),
                                      mock_mode=True, hardware={"nvenc": {"available": False}})
    with pytest.raises(ValueError, match="TG_API_ID"):
        telegram_worker._validate_offer({**valid, "source_type": "telegram"})
    asyncio.run(worker.coordinator.aclose())
    asyncio.run(telegram_worker.coordinator.aclose())


def test_local_state_prevents_duplicate_active_assignment_and_outboxes_completion(tmp_path):
    state = LocalTydeState(tmp_path / "state.sqlite3")
    job = {"job_id": "job-1", "attempt_id": "attempt-1", "lease_id": "lease-1",
           "lease_expires_at": time.time() + 60}
    state.record_claim(job, "worker-1")
    state.record_claim(job, "worker-1")  # idempotent same claim
    other = {**job, "attempt_id": "attempt-2", "lease_id": "lease-2"}
    with pytest.raises(RuntimeError):
        state.record_claim(other, "worker-1")
    payload = {"job_id": "job-1", "attempt_id": "attempt-1", "sha256": "a" * 64}
    state.enqueue_completion("job-1", "attempt-1", "lease-1", payload)
    state.enqueue_completion("job-1", "attempt-1", "lease-1", payload)
    assert state.pending_completion_count() == 1
    assert state.pending_completion("attempt-1")["payload"] == payload
    assert state.get_execution("job-1", "attempt-1")["status"] == "AWAITING_ACKNOWLEDGEMENT"
    state.completion_failed("attempt-1", "temporary coordinator loss")
    assert state.pending_completion_count() == 1
    assert state.pending_completion("attempt-1")["attempts"] == 1
    state.completion_acknowledged("job-1", "attempt-1", {"acknowledged": True})
    assert state.pending_completion_count() == 0
    assert state.get_execution("job-1", "attempt-1")["status"] == "COMPLETED"


def test_windows_compatible_single_instance_file_lock(tmp_path):
    path = tmp_path / "worker.lock"
    first, second = FileLock(path), FileLock(path)
    assert first.acquire(blocking=False)
    assert not second.acquire(blocking=False)
    first.release()
    assert second.acquire(blocking=False)
    second.release()


def test_mock_coordinator_hides_source_until_atomic_claim_and_rejects_duplicate_claim(tmp_path):
    async def run():
        coordinator = MockCoordinator(tmp_path / "objects", token=TOKEN)
        job_id = coordinator.enqueue_job(source={"type": "remote_url", "url": "https://media.invalid/private.mp4",
                                                "size_bytes": 100, "file_name": "private.mp4"},
                                         processing={"mode": "auto"}, max_source_bytes=1000)
        transport = httpx.ASGITransport(app=coordinator.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://mock",
                                     headers={"Authorization": f"Bearer {TOKEN}"}) as client:
            register = await client.post("/api/v1/external-workers/register", json={"worker_id": "test-worker", "protocol_version": 1})
            assert register.status_code == 200
            offers = await client.post("/api/v1/external-workers/jobs/offer", json={"worker_id": "test-worker", "slots_available": 1})
            assert offers.status_code == 200
            offer = offers.json()["offers"][0]
            assert offer["job_id"] == job_id
            assert "private.mp4" in json.dumps(offer)
            assert "https://media.invalid/private.mp4" not in json.dumps(offer)
            claim_payload = {"worker_id": "test-worker", "offer_id": offer["offer_id"], "idempotency_key": "claim-1"}
            first, second = await asyncio.gather(client.post("/api/v1/external-workers/jobs/claim", json=claim_payload),
                                                 client.post("/api/v1/external-workers/jobs/claim", json=claim_payload))
            responses = [first, second]
            assert sum(response.status_code == 200 for response in responses) == 1
            assert sum(response.status_code == 409 for response in responses) == 1
            claimed = next(response.json()["job"] for response in responses if response.status_code == 200)
            assert claimed["source"]["url"] == "https://media.invalid/private.mp4"
            assert claimed["portal_source_id"] == "mock-source-1"
        return coordinator, claimed

    coordinator, claimed = asyncio.run(run())
    assert coordinator.jobs[claimed["job_id"]]["status"] == "CLAIMED"


def test_mock_coordinator_fences_expired_lease(tmp_path):
    async def run():
        coordinator = MockCoordinator(tmp_path / "objects", token=TOKEN, lease_seconds=30)
        job_id = coordinator.enqueue_job(source={"type": "remote_url", "url": "https://example.com/video.mp4", "size_bytes": 1},
                                         max_source_bytes=10)
        transport = httpx.ASGITransport(app=coordinator.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://mock",
                                     headers={"Authorization": f"Bearer {TOKEN}"}) as client:
            await client.post("/api/v1/external-workers/register", json={"worker_id": "test-worker", "protocol_version": 1})
            offer = (await client.post("/api/v1/external-workers/jobs/offer", json={"worker_id": "test-worker", "slots_available": 1})).json()["offers"][0]
            claimed = (await client.post("/api/v1/external-workers/jobs/claim", json={"worker_id": "test-worker", "offer_id": offer["offer_id"]})).json()["job"]
            coordinator.jobs[job_id]["lease_expires_at"] = time.time() - 1
            identity = {key: claimed[key] for key in ("worker_id", "attempt_id", "lease_id")}
            renew = await client.post(f"/api/v1/external-workers/jobs/{job_id}/renew", json=identity)
            progress = await client.post(f"/api/v1/external-workers/jobs/{job_id}/progress", json={**identity, "stage": "PROCESSING", "percent": 1})
            status = await client.get(f"/api/v1/external-workers/jobs/{job_id}/status", params=identity)
            assert renew.status_code == 409
            assert progress.status_code == 409
            assert status.status_code == 200
            assert status.json()["status"] == "LEASE_EXPIRED"
    asyncio.run(run())


def test_mock_multipart_completion_verifies_checksum_and_is_idempotent(tmp_path):
    async def run():
        coordinator = MockCoordinator(tmp_path / "objects", token=TOKEN)
        job_id = coordinator.enqueue_job(source={"type": "remote_url", "url": "https://example.com/video.mp4", "size_bytes": 1},
                                         max_source_bytes=10)
        transport = httpx.ASGITransport(app=coordinator.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://mock",
                                     headers={"Authorization": f"Bearer {TOKEN}"}) as client:
            await client.post("/api/v1/external-workers/register", json={"worker_id": "test-worker", "protocol_version": 1})
            offer = (await client.post("/api/v1/external-workers/jobs/offer", json={"worker_id": "test-worker", "slots_available": 1})).json()["offers"][0]
            job = (await client.post("/api/v1/external-workers/jobs/claim", json={"worker_id": "test-worker", "offer_id": offer["offer_id"]})).json()["job"]
            content = b"validated test media bytes"
            digest = hashlib.sha256(content).hexdigest()
            identity = {"worker_id": job["worker_id"], "attempt_id": job["attempt_id"], "lease_id": job["lease_id"]}
            intent_body = {**identity,
                "storage_target": "mock-r2", "file_name": "out.mp4", "mime_type": "video/mp4",
                "file_size_bytes": len(content), "sha256": digest, "part_size_bytes": 5 * 1024 * 1024}
            # TeleTyde refuses the upload until this attempt reports a validated output.
            await client.post(f"/api/v1/external-workers/jobs/{job_id}/progress", json={**identity, "stage": "VALIDATING", "percent": 98, "data": {}})
            early = await client.post(f"/api/v1/external-workers/jobs/{job_id}/upload-intent", json=intent_body)
            assert early.status_code == 409 and early.json()["detail"]["code"] == "VALIDATION_REQUIRED"
            await client.post(f"/api/v1/external-workers/jobs/{job_id}/progress", json={**identity, "stage": "VALIDATING", "percent": 100, "data": {}})
            intent = await client.post(f"/api/v1/external-workers/jobs/{job_id}/upload-intent", json=intent_body)
            upload = intent.json()["upload"]
            part_response = await client.put(upload["parts"][0]["url"], content=content)
            assert part_response.status_code == 200
            payload = {**identity, "job_id": job_id, "portal_source_id": job["portal_source_id"],
                       "storage_target": upload["target"], "object_key": upload["object_key"],
                       "upload_id": upload["upload_id"],
                       "parts": [{"part_number": 1, "etag": part_response.headers["etag"].strip('"'), "size_bytes": len(content)}],
                       "file_size_bytes": len(content), "mime_type": "video/mp4", "sha256": digest,
                       "output_filename": "out.mp4"}
            complete = await client.post(f"/api/v1/external-workers/jobs/{job_id}/complete", json=payload)
            duplicate = await client.post(f"/api/v1/external-workers/jobs/{job_id}/complete", json=payload)
            assert complete.status_code == 200
            assert complete.json()["storage_verified"] is True
            assert duplicate.status_code == 200
            assert duplicate.json()["duplicate"] is True
            assert coordinator.jobs[job_id]["verified_sha256"] == digest
            broken_job_id = coordinator.enqueue_job(source={"type": "remote_url", "url": "https://example.com/broken.mp4", "size_bytes": 1}, max_source_bytes=10)
            offer = (await client.post("/api/v1/external-workers/jobs/offer", json={"worker_id": "test-worker", "slots_available": 1})).json()["offers"][0]
            bad_job = (await client.post("/api/v1/external-workers/jobs/claim", json={"worker_id": "test-worker", "offer_id": offer["offer_id"]})).json()["job"]
            bad_identity = {"worker_id": bad_job["worker_id"], "attempt_id": bad_job["attempt_id"], "lease_id": bad_job["lease_id"]}
            await client.post(f"/api/v1/external-workers/jobs/{broken_job_id}/progress", json={**bad_identity, "stage": "VALIDATING", "percent": 100, "data": {}})
            bad_intent = (await client.post(f"/api/v1/external-workers/jobs/{broken_job_id}/upload-intent", json={**bad_identity,
                "storage_target":"mock-r2","file_name":"bad.mp4","mime_type":"video/mp4","file_size_bytes":len(content),
                "sha256":"0"*64,"part_size_bytes":5*1024*1024})).json()["upload"]
            bad_part = await client.put(bad_intent["parts"][0]["url"], content=content)
            bad_completion = {**bad_identity,"job_id":broken_job_id,"portal_source_id":bad_job["portal_source_id"],
                "storage_target":bad_intent["target"],"object_key":bad_intent["object_key"],"upload_id":bad_intent["upload_id"],
                "parts":[{"part_number":1,"etag":bad_part.headers["etag"].strip('"'),"size_bytes":len(content)}],
                "file_size_bytes":len(content),"mime_type":"video/mp4","sha256":"0"*64,"output_filename":"bad.mp4"}
            rejected = await client.post(f"/api/v1/external-workers/jobs/{broken_job_id}/complete", json=bad_completion)
            assert rejected.status_code == 422
            assert coordinator.jobs[broken_job_id]["status"] == "VALIDATING"
    asyncio.run(run())


class Rig:
    """A real worker against the mock coordinator, with no sockets."""

    def __init__(self, tmp_path, *, put_failures=0, lose=()):
        self.source = tmp_path / "movie.mkv"
        # Not decodable media: anything that hands it to FFmpeg fails.
        self.source.write_bytes(b"original movie bytes" * 4096)
        self.coordinator = MockCoordinator(tmp_path / "objects", token=TOKEN)
        self.put_failures, self.lose, self.requests = put_failures, list(lose), []
        inner = httpx.ASGITransport(app=self.coordinator.app)
        rig = self

        class Link(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                if request.method == "PUT" and rig.put_failures:
                    rig.put_failures -= 1
                    raise httpx.ConnectError("storage unreachable")
                if request.url.path.endswith("/progress"):
                    body = json.loads(await request.aread())
                    rig.requests.append((body["stage"], body["percent"], body["sequence"]))
                    if body["stage"] in rig.lose:
                        rig.lose.remove(body["stage"])
                        raise httpx.ReadTimeout("lost report")
                return await inner.handle_async_request(request)

        settings = replace(make_settings(tmp_path), poll_interval_seconds=0.05, heartbeat_seconds=0.2,
                           accept_jobs=True, disk_reserve_mb=0)
        self.client = httpx.AsyncClient(transport=Link(), base_url="http://mock")
        self.worker = LocalTydeWorker(settings, state=LocalTydeState(settings.state_db), mock_mode=True,
                                      coordinator=CoordinatorClient("http://mock", "test-worker", TOKEN, client=self.client),
                                      transfer_client=self.client, hardware={"nvenc": {"available": False}})

    def enqueue(self, mode="direct_transfer", **source):
        return self.coordinator.enqueue_job(
            source={"type": "local_file", "path": str(self.source), "file_name": "movie.mkv",
                    "mime_type": "video/x-matroska", "size_bytes": self.source.stat().st_size, **source},
            processing={"mode": mode}, max_source_bytes=10**9)

    async def until(self, condition, seconds=40):
        deadline = time.monotonic() + seconds
        while not condition():
            assert time.monotonic() < deadline, self.worker.state.recent_jobs()
            await asyncio.sleep(0.02)

    def run(self, scenario):
        async def main():
            task = asyncio.create_task(self.worker.run())
            try:
                await scenario()
            finally:
                await self.worker.stop()
                await task
                await self.client.aclose()
        asyncio.run(main())


def test_direct_transfer_uploads_original_bytes_without_media_processing(tmp_path, monkeypatch):
    rig = Rig(tmp_path, lose=["VALIDATING"])  # One lost report must not cost the job.
    monkeypatch.setattr(rig.worker, "_process_media", None)
    job_id = rig.enqueue()

    async def scenario():
        await rig.until(lambda: rig.worker.state.recent_jobs() and
                        rig.worker.state.recent_jobs()[0]["status"] in {"COMPLETED", "FAILED"})
    rig.run(scenario)
    job = rig.coordinator.jobs[job_id]
    assert job["status"] == "COMPLETED"
    assert Path(job["object_path"]).read_bytes() == rig.source.read_bytes()
    assert job["completion"]["processing_method"] == "direct_transfer"
    assert job["completion"]["mime_type"] == "video/x-matroska"
    reports = [row for row in rig.requests if row[0] == "VALIDATING"]
    assert len(reports) == 2 and reports[0] == reports[1] and reports[0][1] == 100
    assert not {"INSPECTING", "PROCESSING"} & {row[0] for row in rig.requests}


def test_direct_transfer_rejects_a_changed_original_before_uploading(tmp_path):
    rig = Rig(tmp_path)
    job_id = rig.enqueue(size_bytes=5)

    async def scenario():
        await rig.until(lambda: rig.worker.state.failed_jobs())
    rig.run(scenario)
    assert "original has changed" in rig.worker.state.failed_jobs()[0]["last_error"]
    assert not rig.coordinator.uploads and rig.coordinator.jobs[job_id]["status"] == "FAILED"


def test_upload_retry_reuses_the_validated_output(tmp_path, monkeypatch):
    monkeypatch.setattr("app.localtyde.uploader.retry_delay", lambda *_: 0)
    rig = Rig(tmp_path, put_failures=4)  # Exactly one exhausted part budget.
    encodes = []

    async def encode(job, directory, source_path, source_info, options, timings, event):
        encodes.append(job["attempt_id"])
        output = directory / "output.mp4"
        output.write_bytes(b"encoded %d" % len(encodes))
        timings["processing_seconds"] = 1.0
        job["checkpoint"].update(
            output_validated=True, output_path=str(output.resolve()), output_filename="movie.mp4",
            output_sha256=hashlib.sha256(output.read_bytes()).hexdigest(), output_size_bytes=output.stat().st_size,
            output_mime_type="video/mp4", source_metadata={}, output_metadata={},
            processing_result={"method": "video_transcode"}, timings=timings)
    monkeypatch.setattr(rig.worker, "_process_media", encode)
    job_id = rig.enqueue("720p_compact")

    async def scenario():
        await rig.until(lambda: rig.coordinator.jobs[job_id]["status"] == "COMPLETED")
        await rig.until(lambda: rig.worker.state.recent_jobs()[0]["status"] == "COMPLETED")
    rig.run(scenario)
    assert len(encodes) == 1
    assert Path(rig.coordinator.jobs[job_id]["object_path"]).read_bytes() == b"encoded 1"


def test_exhausted_download_returns_to_the_teletyde_queue(tmp_path, monkeypatch):
    from app.localtyde.transfers import RetryBudgetExhausted
    rig = Rig(tmp_path)
    download, calls = rig.worker._acquirer.download, []

    async def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise RetryBudgetExhausted("relay sent no data")
        return await download(*args, **kwargs)
    monkeypatch.setattr(rig.worker._acquirer, "download", flaky)
    job_id = rig.enqueue()

    async def scenario():
        await rig.until(lambda: rig.worker.state.recent_jobs() and
                        any(row["status"] == "COMPLETED" for row in rig.worker.state.recent_jobs()))
    rig.run(scenario)
    assert rig.coordinator.jobs[job_id]["attempts"] == 2
    assert sorted(row["status"] for row in rig.worker.state.recent_jobs()) == ["COMPLETED", "RELEASED"]
    assert not rig.worker.state.failed_jobs()


def test_failed_jobs_can_be_retried_from_the_monitor(tmp_path, monkeypatch):
    from app.localtyde.dashboard import create_dashboard_app
    rig = Rig(tmp_path)
    prepare = rig.worker._prepare_original

    def broken(*args):
        raise ValueError("permanent problem at https://storage.invalid/key?signature=secret")
    monkeypatch.setattr(rig.worker, "_prepare_original", broken)
    job_id, finished = rig.enqueue(), rig.enqueue()

    async def scenario():
        await rig.until(lambda: len(rig.worker._failed_jobs()) == 2)
        await rig.until(lambda: {rig.coordinator.jobs[i]["status"] for i in (job_id, finished)} == {"FAILED"})
        rig.coordinator.jobs[finished]["status"] = "COMPLETED"  # Finished elsewhere in the meantime.
        monkeypatch.setattr(rig.worker, "_prepare_original", prepare)
        app = create_dashboard_app(rig.worker)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://localhost") as monitor:
            assert (await monitor.get("/")).status_code == 200
            headers = {"Origin": "http://localhost", "X-CSRF-Token": (await monitor.get("/api/session")).json()["csrf"]}

            async def retry(name):
                return await monitor.post("/api/control/retry", json={"job_id": name}, headers=headers)
            status = (await monitor.get("/api/status")).json()
            assert status["failed_jobs"] == 2
            assert {row["error"] for row in status["failed"]} == {"permanent problem at [link]"}
            assert str(rig.source) not in json.dumps(status) and "secret" not in json.dumps(status)
            assert (await retry("unknown")).status_code == 404
            assert (await retry(job_id)).json()["requeued"] == 1
            assert "Only failed or cancelled" in (await retry(finished)).json()["results"][0]["message"]
            await rig.until(lambda: rig.coordinator.jobs[job_id]["status"] == "COMPLETED")
            assert (await monitor.get("/api/status")).json()["failed"] == []
    rig.run(scenario)
