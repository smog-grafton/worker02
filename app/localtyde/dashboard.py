"""Authenticated worker monitor. It observes and controls this worker only."""
from __future__ import annotations

import asyncio
import hmac
import secrets
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, ConfigDict, Field

from app.localtyde.auth import SESSION_SECONDS, Sessions, Throttle, check_password, valid_hash
from app.localtyde.settings import LOOPBACK, ConfigurationError

UI = Path(__file__).with_name("ui")
ASSETS = {"monitor.css": "text/css", "monitor.js": "text/javascript", "login.js": "text/javascript",
          "inter.woff2": "font/woff2", "mark.svg": "image/svg+xml"}
HEADERS = {
    "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; "
                               "img-src 'self'; connect-src 'self'; form-action 'self'; base-uri 'none'; "
                               "frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store", "Cross-Origin-Opener-Policy": "same-origin",
}


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Login(Strict):
    username: str = Field(max_length=200)
    password: str = Field(max_length=1000)


class Intake(Strict):
    action: Literal["pause", "resume", "drain"]


class Retry(Strict):
    job_id: str = Field(max_length=128)


class Limits(Strict):
    max_active_jobs: int | None = Field(default=None, ge=1, le=6)
    migration_slots: int | None = Field(default=None, ge=0, le=4)
    ordinary_slots: int | None = Field(default=None, ge=0, le=6)
    max_cpu_jobs: int | None = Field(default=None, ge=0, le=2)


def check_monitor_settings(settings) -> None:
    """A monitor that others can reach must have a password."""
    if settings.dashboard_host in LOOPBACK and not settings.monitor_password_hash:
        return
    if not valid_hash(settings.monitor_password_hash) or len(settings.monitor_session_secret or "") < 32:
        raise ConfigurationError(
            "The monitor is reachable from outside this machine but has no sign-in. Set LOCALTYDE_MONITOR_PASSWORD_HASH "
            "and LOCALTYDE_MONITOR_SESSION_SECRET with `python -m app.localtyde.provision`.")


def create_dashboard_app(worker) -> FastAPI:
    settings = worker.settings
    check_monitor_settings(settings)
    app = FastAPI(title="Worker monitor", docs_url=None, redoc_url=None, openapi_url=None)
    # Without a configured login the monitor is bound to loopback, for one local user.
    local = not settings.monitor_password_hash
    sessions = Sessions(settings.monitor_session_secret or secrets.token_hex(32), worker.state)
    throttle, checking = Throttle(), asyncio.Semaphore(1)
    # The __Host- prefix makes browsers require HTTPS and refuse other subdomains.
    cookie = "tydeworker_session" if local else "__Host-tydeworker_session"

    def signed_in(request: Request) -> str | None:
        value = request.cookies.get(cookie)
        return value if sessions.valid(value) else None

    def same_origin(request: Request) -> bool:
        origin = urlsplit(request.headers.get("origin") or "")
        expected = urlsplit(settings.monitor_url).netloc if settings.monitor_url else request.headers.get("host", "")
        return bool(origin.netloc) and origin.netloc.lower() == expected.lower()

    def client(request: Request) -> str:
        # The proxy appends the address it saw, so only the last entry is trustworthy.
        forwarded = request.headers.get("x-forwarded-for", "").split(",")[-1].strip()
        return forwarded or (request.client.host if request.client else "unknown")

    def set_session(response, value: str):
        response.set_cookie(cookie, value, max_age=SESSION_SECONDS, httponly=True, secure=not local,
                            samesite="strict", path="/")
        return response

    @app.middleware("http")
    async def protect(request: Request, call_next):
        path = request.url.path
        public = path in {"/health", "/login"} or path.startswith("/assets/")
        if local and urlsplit("//" + request.headers.get("host", "")).hostname not in LOOPBACK:
            # Stops a web page from reaching a local monitor through its own domain name.
            response = JSONResponse({"detail": "Open this monitor through localhost"}, 400)
        elif not public and not (local and path == "/") and not signed_in(request):
            response = RedirectResponse("/login", 303) if path == "/" else JSONResponse({"detail": "Sign in to continue"}, 401)
        elif request.method not in {"GET", "HEAD"} and not same_origin(request):
            response = JSONResponse({"detail": "This request did not come from the monitor"}, 403)
        elif (request.method not in {"GET", "HEAD"} and path != "/login" and not hmac.compare_digest(
                request.headers.get("x-csrf-token", "").encode(), sessions.csrf(request.cookies.get(cookie) or "").encode())):
            response = JSONResponse({"detail": "Reload the page and try again"}, 403)
        else:
            response = await call_next(request)
        for name, value in HEADERS.items():
            response.headers.setdefault(name, value)
        return response

    @app.get("/health")
    async def health():
        """Liveness only. A coordinator outage must not restart the container."""
        return {"status": "ok"}

    @app.get("/api/ready")
    async def ready():
        problems = [reason for reason, bad in (("not_running", worker.phase != "running"),
                                               ("coordinator_offline", not worker._connected)) if bad]
        return JSONResponse({"ready": not problems, "phase": worker.phase, "problems": problems,
                             "intake": worker.intake()}, 503 if problems else 200)

    @app.get("/")
    async def index(request: Request):
        page = FileResponse(UI / "monitor.html", media_type="text/html")
        return set_session(page, sessions.issue()) if local and not signed_in(request) else page

    @app.get("/login")
    async def login_page(request: Request):
        return RedirectResponse("/", 303) if local or signed_in(request) else FileResponse(UI / "login.html", media_type="text/html")

    @app.post("/login")
    async def login(body: Login, request: Request):
        if local:
            raise HTTPException(404)
        address = client(request)
        if wait := throttle.wait(address):
            raise HTTPException(429, "Too many attempts. Try again later.", headers={"Retry-After": str(wait)})
        async with checking:
            correct = await asyncio.to_thread(check_password, body.password, settings.monitor_password_hash)
        if not (hmac.compare_digest(body.username.encode(), settings.monitor_username.encode()) and correct):
            throttle.failed(address)
            raise HTTPException(401, "That username and password do not match.")
        throttle.clear(address)
        return set_session(JSONResponse({"signed_in": True}), sessions.issue())

    @app.post("/logout")
    async def logout():
        sessions.end_all()
        response = JSONResponse({"signed_out": True})
        response.delete_cookie(cookie, path="/", secure=not local, httponly=True, samesite="strict")
        return response

    @app.get("/assets/{name}")
    async def asset(name: str):
        if name not in ASSETS:
            raise HTTPException(404)
        return FileResponse(UI / name, media_type=ASSETS[name], headers={"Cache-Control": "public, max-age=300"})

    @app.get("/api/session")
    async def session(request: Request):
        return {"csrf": sessions.csrf(request.cookies.get(cookie) or ""), "worker": {
            "id": settings.worker_id, "name": settings.display_name}, "can_sign_out": not local}

    @app.get("/api/status")
    async def status():
        return await asyncio.to_thread(worker.status)

    @app.get("/api/jobs")
    async def jobs(state: Literal["all", "active", "completed", "failed", "released"] = "all",
                   kind: Literal["all", "migration", "ordinary"] = "all", q: str = ""):
        return {"jobs": await asyncio.to_thread(lambda: worker.history(state=state, kind=kind, query=q[:200]))}

    @app.get("/api/jobs/{job_id}")
    async def job(job_id: str):
        try:
            return await asyncio.to_thread(worker.inspect, job_id)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc

    @app.post("/api/control/intake")
    async def intake(body: Intake):
        try:
            return await worker.set_intake(body.action)
        except RuntimeError as exc:
            raise HTTPException(409, str(exc)) from exc

    @app.post("/api/control/limits")
    async def limits(body: Limits):
        try:
            return await worker.set_limits(body.model_dump(exclude_none=True))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.post("/api/control/retry")
    async def retry(body: Retry):
        """Ask TeleTyde to queue one failed ordinary job again."""
        try:
            return await worker.retry_failed(body.job_id)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(409, str(exc)) from exc

    return app
