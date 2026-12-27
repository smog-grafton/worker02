"""Configuration, credentials, the monitor's access rules and the worker's own admission."""
from __future__ import annotations

import asyncio
import json
import os
import re
import socket
import stat
import time
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from app.localtyde import provision, worker as worker_module
from app.localtyde.auth import check_password, hash_password, valid_hash
from app.localtyde.dashboard import create_dashboard_app
from app.localtyde.hardware import capabilities, detect_hardware
from app.localtyde.mock_coordinator import MockCoordinator
from app.localtyde.protocol import CoordinatorClient
from app.localtyde.settings import ConfigurationError, LocalTydeSettings, display_name, foreign_path
from app.localtyde.state import LocalTydeState
from app.localtyde.worker import LocalTydeWorker
from app.remote_url import RemoteUrlClient, RemoteUrlError
from test_localtyde_worker import TOKEN, make_settings

PASSWORD = "correct horse battery staple"
HASH = hash_password(PASSWORD)
SITE = "https://worker77.example.com"


def make_worker(tmp_path, *, transport=None, state=None, **values):
    settings = replace(make_settings(tmp_path), **{**dict(accept_jobs=True, migration_enabled=True, ordinary_slots=1, video_encoder="cpu",
                       max_gpu_jobs=0, disk_reserve_mb=0, memory_reserve_mb=0, heartbeat_seconds=.05, poll_interval_seconds=.05), **values})
    coordinator = MockCoordinator(tmp_path / "objects", token=TOKEN)
    client = httpx.AsyncClient(transport=transport or httpx.ASGITransport(app=coordinator.app), base_url="http://mock")
    worker = LocalTydeWorker(settings, state=state or LocalTydeState(settings.state_db), mock_mode=True, transfer_client=client,
                             coordinator=CoordinatorClient("http://mock", settings.worker_id, TOKEN, client=client),
                             hardware={"nvenc": {"available": False}})
    return worker, coordinator


async def until(condition, seconds=10):
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline
        await asyncio.sleep(.01)


# --- Configuration ---

@pytest.mark.parametrize("value", [r"C:\ffmpeg\bin\ffmpeg.exe", "D:/media", r"%LOCALAPPDATA%\LocalTyde", "/Users/someone/data",
                                   "/Applications/XAMPP/x", "/opt/homebrew/bin/ffmpeg"])
def test_paths_from_other_systems_are_recognised(value):
    assert foreign_path(value, "linux")


@pytest.mark.parametrize("name,value,message", [
    ("LOCALTYDE_HOME", r"C:\Users\x\LocalTyde", "another operating system"),
    ("LOCALTYDE_WORK_DIR", "relative/work", "absolute path"),
    ("FFMPEG_BINARY", r"C:\ffmpeg\ffmpeg.exe", "another operating system"),
    ("FFPROBE_BINARY", "/no/such/ffprobe", "not an executable"),
    ("LOCALTYDE_COORDINATOR_URL", "http://teletyde.example.com", "https://"),
    ("LOCALTYDE_WORKER_ID", "worker 02/..", "unique ID"),
    ("LOCALTYDE_WORKER_ID", "", "unique ID"),
    ("LOCALTYDE_MIGRATION_SLOTS", "5", "between 0 and 4"),
    ("LOCALTYDE_DISK_RESERVE_MB", "15 GB", "whole number"),
])
def test_bad_configuration_stops_startup_and_names_the_variable(monkeypatch, name, value, message):
    monkeypatch.setenv(name, value)
    with pytest.raises(ConfigurationError, match=message) as caught:
        LocalTydeSettings.load()
    assert name in str(caught.value)


def test_a_second_worker_needs_only_another_id(monkeypatch, tmp_path):
    monkeypatch.setenv("LOCALTYDE_DATA_ROOT", str(tmp_path))
    found = []
    for worker_id in ("worker02", "vps-de.3"):
        monkeypatch.setenv("LOCALTYDE_WORKER_ID", worker_id)
        found.append(LocalTydeSettings.load())
    first, second = found
    assert (first.display_name, second.display_name) == ("Worker 02", "Vps De 3")
    root = tmp_path.resolve()
    assert first.home == root / "worker02" and second.state_db.is_relative_to(root / "vps-de.3")
    assert not {first.home, first.state_db, first.work_dir, first.log_dir} & {second.home, second.state_db, second.work_dir, second.log_dir}


@pytest.mark.skipif(not hasattr(os, "getuid") or os.getuid() == 0, reason="Root ignores folder permissions")
def test_unwritable_volume_is_explained_at_startup(tmp_path):
    settings = make_settings(tmp_path)
    locked = tmp_path / "volume"
    locked.mkdir(mode=0o500)
    with pytest.raises(ConfigurationError, match=f"not writable by user {os.getuid()}"):
        replace(settings, home=locked / "worker").prepare_directories()


def test_cpu_worker_never_probes_or_claims_a_gpu(tmp_path, monkeypatch):
    monkeypatch.setattr("app.localtyde.hardware.nvidia_status", lambda *a, **k: pytest.fail("GPU probe on a CPU worker"))
    settings = replace(make_settings(tmp_path), max_gpu_jobs=0, video_encoder="cpu")
    advertised = capabilities(settings, detect_hardware(settings, smoke=True), [])
    text = json.dumps(advertised).lower()
    assert advertised["nvenc_proven"] is False and advertised["nvdec_proven"] is False
    assert "h264_nvenc" not in json.dumps(advertised["supported_encoders"]) and str(tmp_path).lower() not in text


# --- Provisioning ---

def test_provisioning_is_private_repeatable_and_silent(tmp_path, capsys):
    private = tmp_path / "private"
    provision.main(["worker77", "--private", str(private), "--monitor-url", SITE])
    folder = private / "worker77"
    env, delta, login = folder / "worker.env", folder / "coordinator-token-hash.json", folder / "monitor-login.txt"
    first = {path: path.read_text() for path in (env, delta, login)}
    for path in first:
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(folder.stat().st_mode) == 0o700
    values = provision.dotenv_values(env)
    token, password = values["LOCALTYDE_WORKER_TOKEN"], re.search("Password: (.+)", first[login])[1]
    assert len(token) >= 43 and json.loads(first[delta]) == {"worker77": provision.fingerprint(token)}
    assert password == values["LOCALTYDE_MONITOR_PASSWORD"] and "$" not in first[env]
    assert values["LOCALTYDE_MONITOR_URL"] == SITE and "replace-me" not in first[env]

    provision.main(["worker77", "--private", str(private)])
    assert {path: path.read_text() for path in first} == first
    output = capsys.readouterr().out
    assert not any(secret in output for secret in (token, password, provision.fingerprint(token), values["LOCALTYDE_MONITOR_SESSION_SECRET"]))

    provision.main(["worker77", "--private", str(private), "--rotate-password"])
    again = provision.dotenv_values(env)
    assert again["LOCALTYDE_WORKER_TOKEN"] == token and again["LOCALTYDE_MONITOR_PASSWORD"] != password
    provision.main(["worker77", "--private", str(private), "--rotate"])
    assert provision.dotenv_values(env)["LOCALTYDE_WORKER_TOKEN"] != token


def test_provisioning_keeps_a_login_the_operator_already_has(tmp_path):
    target = tmp_path / "worker.env"
    for line in ("LOCALTYDE_MONITOR_PASSWORD=my own words", f"LOCALTYDE_MONITOR_PASSWORD_HASH={HASH}"):
        target.write_text(f"LOCALTYDE_WORKER_ID=worker77\n{line}\n")
        provision.main(["worker77", "--output", str(target), "--private", str(tmp_path / "private")])
        name, value = line.split("=", 1)
        assert provision.dotenv_values(target)[name] == value
        assert not (tmp_path / "private/worker77/monitor-login.txt").exists()


def test_a_plain_password_wins_over_a_hash(monkeypatch):
    monkeypatch.setenv("LOCALTYDE_WORKER_ID", "worker77")
    monkeypatch.setenv("LOCALTYDE_MONITOR_PASSWORD_HASH", HASH)
    assert LocalTydeSettings.load().monitor_password_hash == HASH
    monkeypatch.setenv("LOCALTYDE_MONITOR_PASSWORD", " p@$$ word#1 ")
    settings = LocalTydeSettings.load()
    assert check_password("p@$$ word#1", settings.monitor_password_hash) and not check_password(PASSWORD, settings.monitor_password_hash)
    assert "p@$$" not in repr(settings)


def test_provisioning_never_overwrites_another_worker(tmp_path):
    target = tmp_path / "worker.env"
    target.write_text("LOCALTYDE_WORKER_ID=existing\nLOCALTYDE_WORKER_TOKEN=keep\n")
    with pytest.raises(SystemExit, match="belongs to existing"):
        provision.main(["worker77", "--output", str(target), "--private", str(tmp_path / "private")])
    assert "TOKEN=keep" in target.read_text()


def test_merge_keeps_every_authorized_worker(tmp_path):
    current = {"windows-pc": "a" * 64, "other": "b" * 64}
    assert provision.merge(current, {"worker77": "c" * 64}) == {**current, "worker77": "c" * 64}
    assert provision.merge(current, {"other": "b" * 64}) == current
    with pytest.raises(SystemExit, match="already has a different token"):
        provision.merge(current, {"other": "d" * 64})
    assert provision.merge(current, {"other": "d" * 64}, replace=True)["windows-pc"] == "a" * 64
    with pytest.raises(SystemExit, match="shares a token"):
        provision.merge(current, {"worker77": "a" * 64})
    for broken in ([], {"x": "short"}, {"bad id": "a" * 64}):
        with pytest.raises(SystemExit):
            provision.merge(broken, {})


# --- Monitor ---

@pytest.fixture
def monitor(tmp_path):
    worker, _ = make_worker(tmp_path, worker_id="worker77", dashboard_host="0.0.0.0", monitor_url=SITE,
                            monitor_password_hash=HASH, monitor_session_secret="s" * 40)
    worker._connected = True
    with TestClient(create_dashboard_app(worker), base_url=SITE, follow_redirects=False) as client:
        yield SimpleNamespace(client=client, worker=worker)
    asyncio.run(worker.coordinator.aclose())


def sign_in(client, password=PASSWORD, username="operator", **headers):
    return client.post("/login", json={"username": username, "password": password}, headers={"Origin": SITE, **headers})


def test_public_monitor_reveals_nothing_without_signing_in(monitor):
    client = monitor.client
    assert client.get("/health").json() == {"status": "ok"}
    assert client.get("/").headers["location"] == "/login"
    for path in ("/api/status", "/api/ready", "/api/session", "/api/jobs", "/api/jobs/x", "/docs", "/openapi.json", "/nope"):
        reply = client.get(path)
        assert reply.status_code == 401 and "worker77" not in reply.text
    assert client.post("/api/control/intake", json={"action": "pause"}, headers={"Origin": SITE}).status_code == 401
    assert monitor.worker.accept_jobs
    page = client.get("/login")
    assert page.status_code == 200 and "default-src 'none'" in page.headers["content-security-policy"]
    assert client.get("/assets/../worker.py").status_code in (401, 404)


def test_sign_in_controls_and_sign_out(monitor):
    client = monitor.client
    assert sign_in(client, "wrong").status_code == 401 and sign_in(client, username="admin").status_code == 401
    assert client.post("/login", json={"username": "operator", "password": PASSWORD}).status_code == 403
    reply = sign_in(client)
    cookie = reply.headers["set-cookie"]
    assert reply.status_code == 200 and cookie.startswith("__Host-")
    assert all(flag in cookie.lower() for flag in ("httponly", "secure", "samesite=strict", "path=/"))
    token = client.get("/api/session").json()["csrf"]

    def pause(**headers):
        return client.post("/api/control/intake", json={"action": "pause"}, headers=headers)
    assert pause(Origin=SITE).status_code == 403
    assert pause(Origin="https://evil.example", **{"X-CSRF-Token": token}).status_code == 403
    assert monitor.worker.accept_jobs
    assert pause(Origin=SITE, **{"X-CSRF-Token": token}).json()["reason"] == "paused"
    assert client.get("/api/status").json()["intake"]["reason"] == "paused"
    good = {"Origin": SITE, "X-CSRF-Token": token}
    assert client.post("/api/control/limits", json={"max_gpu_jobs": 1}, headers=good).status_code == 422
    assert client.post("/api/control/limits", json={"migration_slots": 1}, headers=good).json()["migration_slots"] == 1
    old = dict(client.cookies)
    assert client.post("/logout", headers=good).status_code == 200
    client.cookies.update(old)
    assert client.get("/api/status").status_code == 401  # A copied cookie stops working too.


def test_password_guessing_is_slowed_per_address(monitor):
    for _ in range(5):
        assert sign_in(monitor.client, "wrong", **{"X-Forwarded-For": "203.0.113.9"}).status_code == 401
    blocked = sign_in(monitor.client, **{"X-Forwarded-For": "198.51.100.1, 203.0.113.9"})
    assert blocked.status_code == 429 and int(blocked.headers["retry-after"]) > 0
    assert sign_in(monitor.client, **{"X-Forwarded-For": "198.51.100.7"}).status_code == 200


def test_tampered_and_expired_sessions_are_refused(monitor, monkeypatch):
    sign_in(monitor.client)
    (name, value), = monitor.client.cookies.items()
    body, _, signature = value.partition(".")
    for forged in (body + ".", "x" + value, body + "." + signature[::-1], ".", "é.é"):
        assert monitor.client.get("/api/status", headers={"Cookie": f"{name}={forged}".encode()}).status_code == 401
    now = time.time()
    monkeypatch.setattr("app.localtyde.auth.time.time", lambda: now + 13 * 3600)
    assert monitor.client.get("/api/status").status_code == 401


def test_monitor_refuses_to_start_open_to_the_network(tmp_path):
    for values in ({}, {"monitor_password_hash": HASH}, {"monitor_password_hash": "plain", "monitor_session_secret": "s" * 40}):
        worker, _ = make_worker(tmp_path, dashboard_host="0.0.0.0", **values)
        with pytest.raises(ConfigurationError, match="no sign-in"):
            create_dashboard_app(worker)
    assert valid_hash(HASH) and not valid_hash("scrypt:1:a:b") and not valid_hash(None)


def test_local_monitor_ignores_foreign_host_names(tmp_path):
    worker, _ = make_worker(tmp_path)
    with TestClient(create_dashboard_app(worker), base_url="http://127.0.0.1:8766") as client:
        assert client.get("/").status_code == 200 and client.get("/api/status").status_code == 200
        assert client.get("/api/status", headers={"Host": "rebound.example"}).status_code == 400


def test_payloads_never_contain_credentials_or_signed_links(tmp_path):
    worker, _ = make_worker(tmp_path, worker_id="worker77")
    secret = "https://origin.invalid/a.mp4?X-Amz-Signature=deadbeef"
    worker.state.record_claim({"job_id": "job", "attempt_id": "attempt", "lease_id": "lease-secret", "lease_expires_at": time.time() + 99,
                               "source": {"url": secret, "size_bytes": 5, "file_name": "a.mp4"}, "metadata": {"title": "A"}}, "worker77")
    worker.state.update_execution("job", "attempt", status="FAILED", error=f"GET {secret} failed; Bearer {TOKEN}")
    worker._connection_error = f"no route to {secret}"
    text = json.dumps([worker.status(), worker.history(), worker.inspect("job")])
    for private in ("deadbeef", "lease-secret", TOKEN, "origin.invalid"):
        assert private not in text


# --- Admission ---

def test_pause_and_drain_survive_restarts_but_stops_do_not(tmp_path):
    worker, _ = make_worker(tmp_path)

    async def scenario():
        worker._connected = True
        assert (await worker.set_intake("drain"))["drained"] is True
        again, _ = make_worker(tmp_path, state=worker.state)
        assert again.intake()["reason"] == "draining"
        again._connected = True
        await again.set_intake("resume")
        await again.stop()
        final, _ = make_worker(tmp_path, state=worker.state)
        assert final.intake()["open"] is True
        final._connected = False
        with pytest.raises(RuntimeError, match="not connected"):
            await final.set_intake("resume")
    asyncio.run(scenario())


def test_pressure_closes_intake_and_is_advertised(tmp_path, monkeypatch):
    worker, _ = make_worker(tmp_path, disk_reserve_mb=15360, memory_reserve_mb=1024)
    gib = 1024 ** 3
    free = SimpleNamespace(disk=15 * gib + 100 * 1024 ** 2, memory=8 * gib)
    monkeypatch.setattr(worker_module, "memory", lambda: {"available_bytes": free.memory, "total_bytes": 8 * gib})
    monkeypatch.setattr(worker_module.shutil, "disk_usage", lambda _: SimpleNamespace(free=free.disk, total=150 * gib, used=0))
    assert worker._blocked() is None
    worker._disk_reservations["running"] = gib
    assert worker._blocked() == "disk_low"
    worker._disk_reservations.clear()
    free.memory = gib + 32 * 1024 ** 2
    advertised = worker._capabilities()
    assert advertised["storage_migration"]["accepting"] is False and advertised["storage_migration"]["reason"] == "memory_low"
    assert advertised["available_slots"] == 0


def test_encoding_can_be_turned_off_completely(tmp_path):
    worker, _ = make_worker(tmp_path, max_cpu_jobs=0, ordinary_slots=0)
    assert worker._capabilities()["supported_processing_modes"] == ["direct_transfer"]
    assert worker._free_slots()["ordinary"] == 0 and worker._free_slots()["migration"] == 2


def test_new_container_waits_for_the_old_one(tmp_path):
    async def scenario():
        old, _ = make_worker(tmp_path)
        new, coordinator = make_worker(tmp_path, takeover_seconds=30)
        running = asyncio.create_task(old.run())
        await until(lambda: old.phase == "running" and old._connected)
        waiting = asyncio.create_task(new.run())
        await until(lambda: new.phase == "standby")
        assert new.intake()["reason"] == "standby" and not coordinator.heartbeats
        await old.set_intake("pause")
        await old.stop(grace=1)
        await running
        await until(lambda: new.phase == "running" and new._connected)
        assert new.intake()["reason"] == "paused"  # Choices made during the overlap are kept.
        await new.stop(grace=1)
        await waiting

        third, _ = make_worker(tmp_path, takeover_seconds=0)
        third_run = asyncio.create_task(third.run())
        await until(lambda: third.phase == "running")
        fourth, _ = make_worker(tmp_path, takeover_seconds=0)
        with pytest.raises(RuntimeError, match="already owns"):
            await fourth.run()
        await third.stop(grace=1)
        await third_run
    asyncio.run(scenario())


def test_coordinator_outage_reconnects_without_exiting(tmp_path):
    worker, coordinator = make_worker(tmp_path)
    inner, down = httpx.ASGITransport(app=coordinator.app), [True]

    class Flaky(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            if down[0]:
                raise httpx.ConnectError("refused")
            return await inner.handle_async_request(request)
    worker, coordinator = make_worker(tmp_path, transport=Flaky(), state=worker.state)

    async def scenario():
        nonlocal inner
        inner = httpx.ASGITransport(app=coordinator.app)
        running = asyncio.create_task(worker.run())
        await until(lambda: worker._connection_error)
        assert not running.done() and worker.status()["connection"]["connected"] is False
        down[0] = False
        await until(lambda: worker._connected)
        coordinator.commands.append({"command": "PAUSE_ACQUISITION"})
        await until(lambda: worker._coordinator_paused)
        assert worker.intake()["reason"] == "coordinator_paused" and worker.state.get_setting("accept_jobs") is None
        await worker.stop(grace=1)
        await running
    asyncio.run(scenario())


# --- Source safety ---

@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://example.com/a.mp4", "https://user:pw@example.com/a.mp4", "https:///a.mp4"])
def test_unsafe_source_urls_are_refused(url):
    async def scenario():
        client = RemoteUrlClient(SimpleNamespace())
        with pytest.raises(RemoteUrlError):
            await client.validate_url(url)
        await client.aclose()
    asyncio.run(scenario())


@pytest.mark.parametrize("address", ["127.0.0.1", "10.0.0.4", "169.254.169.254", "192.168.1.1", "::1", "fd00::1"])
def test_every_redirect_hop_must_be_public(address, monkeypatch):
    def resolve(host, *_args, **_kwargs):
        found = address if host == "inside.example" else "93.184.216.34"
        return [(socket.AF_INET6 if ":" in found else socket.AF_INET, socket.SOCK_STREAM, 6, "", (found, 443))]
    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    reached = []

    def reply(request):
        reached.append(request.url.host)
        return httpx.Response(302, headers={"Location": "https://inside.example/a.mp4"})

    async def scenario():
        client = RemoteUrlClient(SimpleNamespace())
        await client.aclose()
        client.client = httpx.AsyncClient(transport=httpx.MockTransport(reply))
        with pytest.raises(RemoteUrlError):
            await client.inspect("https://outside.example/a.mp4")
        await client.aclose()
    asyncio.run(scenario())
    assert set(reached) == {"outside.example"}


def test_names_are_derived_not_hard_coded():
    assert [display_name(name) for name in ("worker02", "worker-03", "vps_paris")] == ["Worker 02", "Worker 03", "Vps Paris"]
