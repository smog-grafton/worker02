from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import mimetypes
import os
import platform
import shutil
import signal
import sys
import time
from dataclasses import replace
from pathlib import Path

import httpx
import uvicorn

from app.localtyde import WORKER_VERSION
from app.localtyde.acquisition import authorize_dedicated_telegram_session
from app.localtyde.dashboard import check_monitor_settings, create_dashboard_app
from app.localtyde.hardware import detect_hardware, resources
from app.localtyde.mock_coordinator import MockCoordinator
from app.localtyde.protocol import CoordinatorClient
from app.localtyde.settings import ConfigurationError, LocalTydeSettings
from app.localtyde.state import LocalTydeState
from app.localtyde.worker import LocalTydeWorker
from app.processing_profiles import normalize_processing_options

LOG = logging.getLogger("localtyde")
MOCK_TOKEN = "localtyde-isolated-mock-token"


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="localtyde", description="External media worker for TeleTyde")
    sub = root.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="Start the worker and its monitor")
    doctor = sub.add_parser("doctor", help="Inspect environment without showing secret values")
    doctor.add_argument("--json", action="store_true", dest="json_output")
    sub.add_parser("telegram-login", help="Create a Telegram session for LOCALTYDE_TRANSFER_MODE=original")
    mock = sub.add_parser("mock-server", help="Run the loopback-only mock TeleTyde coordinator")
    mock.add_argument("--host", default="127.0.0.1")
    mock.add_argument("--port", type=int, default=8767)
    mock_run = sub.add_parser("mock-run", help="Run one local file through the isolated mock coordinator and storage")
    mock_run.add_argument("--source", required=True)
    mock_run.add_argument("--mode", default="auto")
    bench = sub.add_parser("benchmark", help="Run measured CPU/GPU/media pipeline benchmarks")
    bench.add_argument("--source", default="")
    bench.add_argument("--report", default="")
    return root


class _Server(uvicorn.Server):
    """The worker owns SIGTERM, so the monitor stays up while work drains."""

    @contextlib.contextmanager
    def capture_signals(self):
        yield


def unmounted_root(settings: LocalTydeSettings) -> bool:
    """In a container, state outside a mounted volume disappears with the next deploy."""
    return Path("/.dockerenv").exists() and not any(os.path.ismount(path) for path in (settings.home, *settings.home.parents[:-1]))


async def _serve_worker(settings: LocalTydeSettings) -> None:
    check_monitor_settings(settings)
    settings.prepare_directories()
    if unmounted_root(settings):
        LOG.warning("%s is not on a persistent volume. A new deploy would lose job state and receipts", settings.home)
    worker = LocalTydeWorker(settings)
    server = _Server(uvicorn.Config(create_dashboard_app(worker), host=settings.dashboard_host, port=settings.dashboard_port,
                                    log_level="warning", access_log=False, loop="asyncio", server_header=False,
                                    proxy_headers=False, timeout_graceful_shutdown=3))
    loop = asyncio.get_running_loop()

    def terminate():
        LOG.info("Stopping. New work is refused; running work has %ss to finish", settings.drain_seconds)
        loop.create_task(worker.stop(grace=settings.drain_seconds))

    for name in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(name, terminate)
        except NotImplementedError:  # Windows
            signal.signal(name, lambda *_: loop.call_soon_threadsafe(terminate))
    LOG.info("%s %s: monitor on %s:%s, state in %s", settings.display_name, WORKER_VERSION,
             settings.dashboard_host, settings.dashboard_port, settings.home)
    monitor = asyncio.create_task(server.serve(), name="localtyde-monitor")
    work = asyncio.create_task(worker.run(), name="localtyde-worker")
    try:
        await asyncio.wait({monitor, work}, return_when=asyncio.FIRST_COMPLETED)
        if not work.done():
            await worker.stop(grace=settings.drain_seconds)
        await work
    finally:
        server.should_exit = True
        await asyncio.gather(monitor, return_exceptions=True)


async def _doctor(settings: LocalTydeSettings) -> dict:
    """Check that this machine can run the worker. Never prints a secret or changes the coordinator."""
    checks: list[dict] = []

    def check(name: str, ok: bool, detail: str, *, required: bool = True):
        checks.append({"check": name, "ok": ok, "required": required, "detail": detail})

    try:
        await asyncio.to_thread(settings.prepare_directories)
        check("persistent storage", True, f"{settings.home} is writable")
        if unmounted_root(settings):
            check("persistent volume", False, f"{settings.home} is not on a mounted volume")
    except ConfigurationError as exc:
        check("persistent storage", False, str(exc))
    hardware = await asyncio.to_thread(detect_hardware, settings, smoke=True)
    tools = hardware["media_tools"]
    check("ffmpeg", bool(tools["ffmpeg_version"]), tools["ffmpeg_version"] or "not found")
    check("ffprobe", bool(tools["ffprobe_version"]), tools["ffprobe_version"] or "not found")
    check("HandBrakeCLI", bool(tools["handbrake"]), tools["handbrake_version"] or "not found",
          required=settings.can_encode and settings.ordinary_slots > 0)
    gpu = hardware["nvenc"]["available"]
    check("video encoder", True, "NVENC proven" if gpu else "CPU x264" if settings.max_cpu_jobs else "encoding is turned off")
    use = resources(settings)
    disk, memory = use["disk"], use["memory"]
    check("disk", disk["free_bytes"] > disk["reserve_bytes"],
          f"{disk['free_bytes'] / 1024 ** 3:.1f} GiB free, {disk['reserve_bytes'] / 1024 ** 3:.1f} GiB kept in reserve")
    check("memory", memory["available_bytes"] > settings.memory_reserve_mb * 1024 ** 2,
          f"{memory['available_bytes'] / 1024 ** 3:.1f} of {memory['total_bytes'] / 1024 ** 3:.1f} GiB available")
    check("worker token", bool(settings.worker_token), "configured" if settings.worker_token else "missing")
    try:
        check_monitor_settings(settings)
        check("monitor sign-in", True, "configured" if settings.monitor_password_hash else "not needed on loopback")
    except ConfigurationError as exc:
        check("monitor sign-in", False, str(exc))
    try:
        async with httpx.AsyncClient(timeout=8, follow_redirects=False) as client:
            code = (await client.get(settings.coordinator_url + "/health")).status_code
        check("coordinator", code < 500, f"{settings.coordinator_url} answered HTTP {code}", required=False)
    except httpx.HTTPError as exc:
        check("coordinator", False, f"{settings.coordinator_url} is unreachable ({type(exc).__name__})", required=False)
    return {"worker_id": settings.worker_id, "name": settings.display_name, "version": WORKER_VERSION,
            "system": f"{platform.system()} {platform.machine()}, Python {platform.python_version()}",
            "slots": {"migration": settings.migration_slots if settings.migration_enabled else 0,
                      "ordinary": settings.ordinary_slots, "total": settings.max_active_jobs},
            "paths": {"home": str(settings.home), "state": str(settings.state_db), "work": str(settings.work_dir)},
            "checks": checks, "ready": all(row["ok"] for row in checks if row["required"])}


def _print_doctor(report: dict) -> None:
    print(f"{report['name']} ({report['worker_id']}) {report['version']} on {report['system']}")
    slots = report["slots"]
    print(f"Slots: {slots['migration']} migration, {slots['ordinary']} ordinary, {slots['total']} in total")
    for row in report["checks"]:
        print(f"  {'ok  ' if row['ok'] else 'FAIL' if row['required'] else 'warn'}  {row['check']}: {row['detail']}")
    print("Ready to run." if report["ready"] else "Not ready. Fix the lines marked FAIL.")


async def _mock_run(settings: LocalTydeSettings, source: str, mode: str) -> int:
    input_path = Path(source).expanduser().resolve()
    if not input_path.is_file() or input_path.is_symlink():
        raise ValueError("Mock-run source must be a regular local media file")
    processing = normalize_processing_options({"mode": mode})
    run_home = settings.home / "mock-runs" / f"{time.strftime('%Y%m%d-%H%M%S')}-{time.time_ns() % 1_000_000_000:09d}"
    run_settings = replace(settings, worker_id="localtyde-mock", worker_token=MOCK_TOKEN,
                            coordinator_url="http://mock", accept_jobs=True, home=run_home,
                            state_db=run_home / "state" / "mock.sqlite3", work_dir=run_home / "work",
                            session_dir=run_home / "sessions", log_dir=run_home / "logs")
    run_settings.prepare_directories()
    coordinator = MockCoordinator(run_home / "object-storage", token=MOCK_TOKEN, lease_seconds=120)
    size = input_path.stat().st_size
    job_id = coordinator.enqueue_job(source={"type": "local_file", "path": str(input_path),
                                              "file_name": input_path.name,
                                              "mime_type": mimetypes.guess_type(input_path.name)[0] or "application/octet-stream",
                                              "size_bytes": size}, processing=processing,
                                    portal_source_id="mock-portal-source", max_source_bytes=max(size * 2, size + 1024))
    transport = httpx.ASGITransport(app=coordinator.app)
    api_client = httpx.AsyncClient(transport=transport, base_url="http://mock")
    transfer_client = httpx.AsyncClient(transport=httpx.ASGITransport(app=coordinator.app), base_url="http://mock")
    client = CoordinatorClient("http://mock", run_settings.worker_id, MOCK_TOKEN, client=api_client)
    worker = LocalTydeWorker(run_settings, state=LocalTydeState(run_settings.state_db), coordinator=client,
                             mock_mode=True, transfer_client=transfer_client)
    run_task = asyncio.create_task(worker.run(), name="localtyde-mock-worker")
    deadline = time.monotonic() + 7200
    try:
        while time.monotonic() < deadline:
            job = coordinator.jobs[job_id]
            if job["status"] in {"COMPLETED", "FAILED"}:
                break
            await asyncio.sleep(0.25)
        else:
            raise TimeoutError("Mock integration did not finish within two hours")
        await worker.stop(drain=True)
        await run_task
        result = coordinator.jobs[job_id]
        completion = result.get("completion") or {}
        print(json.dumps({"job_id": job_id, "status": result["status"],
                          "stage_sequence": [row["stage"] for row in result["events"]],
                          "storage_verified": result.get("verified_sha256") is not None,
                          "encoder_used": completion.get("encoder_used"),
                          "object_key": completion.get("object_key"),
                          "attempt_id": result.get("attempt_id")}, indent=2))
        return 0 if result["status"] == "COMPLETED" else 1
    finally:
        try:
            if not run_task.done():
                await worker.stop(drain=True)
                await run_task
        finally:
            await transfer_client.aclose()
            await api_client.aclose()
            mock_root = (settings.home / "mock-runs").resolve()
            resolved_run = run_home.resolve()
            if mock_root in resolved_run.parents and not run_home.is_symlink() and run_home.is_dir():
                shutil.rmtree(resolved_run)


async def _mock_server(host: str, port: int, settings: LocalTydeSettings) -> None:
    coordinator = MockCoordinator(settings.home / "mock-server-storage", token=MOCK_TOKEN)
    config = uvicorn.Config(coordinator.app, host=host, port=port, log_level="info")
    print(f"Loopback mock coordinator on http://{host}:{port}; isolated storage: {settings.home / 'mock-server-storage'}")
    await uvicorn.Server(config).serve()


async def main_async(args) -> int:
    settings = LocalTydeSettings.load()
    if args.command == "run":
        await _serve_worker(settings)
        return 0
    if args.command == "doctor":
        report = await _doctor(settings)
        if args.json_output:
            print(json.dumps(report, indent=2))
        else:
            _print_doctor(report)
        return 0 if report["ready"] else 1
    settings.prepare_directories()
    if args.command == "telegram-login":
        await authorize_dedicated_telegram_session(settings)
        return 0
    if args.command == "mock-server":
        if args.host not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("Mock coordinator must bind to loopback only")
        await _mock_server(args.host, args.port, settings)
        return 0
    if args.command == "mock-run":
        return await _mock_run(settings, args.source, args.mode)
    if args.command == "benchmark":
        from app.localtyde.benchmark import run_benchmark
        return await asyncio.to_thread(run_benchmark, settings, args.source or None, args.report or None)
    return 2


def configure_logging() -> None:
    # HTTP client INFO records include signed queries, lease IDs and storage URLs.
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s", stream=sys.stdout)


def main() -> None:
    configure_logging()
    try:
        code = asyncio.run(main_async(parser().parse_args()))
    except KeyboardInterrupt:
        code = 130
    except ConfigurationError as exc:
        LOG.error("Configuration problem: %s", exc)
        code = 2
    except Exception as exc:
        LOG.exception("The worker stopped: %s", exc)
        code = 1
    raise SystemExit(code)


if __name__ == "__main__":
    main()
