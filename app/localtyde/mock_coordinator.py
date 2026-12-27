from __future__ import annotations

import asyncio
import hashlib
import json
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse


class MockCoordinator:
    """In-memory TeleTyde protocol simulator with isolated filesystem storage."""

    def __init__(self, storage_dir: str | Path, *, token: str = "mock-worker-token", lease_seconds: int = 120):
        self.storage_dir = Path(storage_dir).resolve()
        self.storage_dir.mkdir(parents=True, exist_ok=True)
        self.token, self.lease_seconds = token, lease_seconds
        self.jobs: dict[str, dict[str, Any]] = {}
        self.workers: dict[str, dict[str, Any]] = {}
        self.offers: dict[str, dict[str, Any]] = {}
        self.uploads: dict[str, dict[str, Any]] = {}
        self.commands: list[dict[str, Any]] = []
        self.heartbeats: list[dict[str, Any]] = []
        self.stream_requests: list[dict[str, Any]] = []
        self.verify_failures = 0
        self._lock = asyncio.Lock()
        self.app = FastAPI(title="LocalTyde mock TeleTyde coordinator", version="1")
        self._routes()

    def enqueue_job(self, *, source: dict, processing: dict | None = None, metadata: dict | None = None,
                    portal_source_id: str = "mock-source-1", max_source_bytes: int = 100_000_000,
                    storage_target: str = "mock-r2") -> str:
        job_id = str(uuid4())
        self.jobs[job_id] = {"job_id": job_id, "status": "QUEUED", "source": source,
                             "processing": processing or {"mode": "auto"}, "metadata": metadata or {},
                             "portal_source_id": portal_source_id, "max_source_bytes": max_source_bytes,
                             "storage_target": storage_target, "created_at": time.time(), "events": [],
                             "cancel_requested": False, "worker_id": None, "attempt_id": None, "lease_id": None,
                             "lease_expires_at": None, "offer_id": None, "completion": None,
                             "uploaded_parts": {}, "object_path": None, "validated": False, "attempts": 0}
        return job_id

    def enqueue_migration(self, url: str, size: int, *, name: str = "movie.mp4", etag: str | None = None,
                          title: str | None = None, policy: str | None = "relaxed") -> str:
        job_id = self.enqueue_job(
            source={"type": "remote_url", "url": url, "size_bytes": size, "file_name": name, "mime_type": "video/mp4",
                    "validators": {"etag": etag, "last_modified": None}},
            processing={"mode": "direct_transfer"}, max_source_bytes=size,
            metadata={"purpose": "storage_migration", "origin_source_id": "11",
                      **({"validation_policy": policy} if policy else {}), **({"title": title} if title else {})})
        self.jobs[job_id]["migration"] = True
        return job_id

    def _routes(self) -> None:
        app = self.app

        async def auth(authorization: str | None) -> None:
            if authorization != f"Bearer {self.token}":
                raise HTTPException(401, detail={"code": "UNAUTHENTICATED", "message": "Invalid mock worker token"})

        def job_for(job_id: str) -> dict:
            job = self.jobs.get(job_id)
            if not job:
                raise HTTPException(404, detail={"code": "JOB_NOT_FOUND", "message": "Job does not exist"})
            return job

        @app.post("/api/v1/external-workers/register")
        async def register(request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            worker_id = str(body.get("worker_id") or "")
            if body.get("protocol_version") != 1 or not worker_id:
                raise HTTPException(400, detail={"code": "INVALID_REGISTRATION", "message": "Worker identity/version invalid"})
            self.workers[worker_id] = {"capabilities": body.get("capabilities", {}), "last_seen": time.time()}
            return {"registered": True, "worker_id": worker_id, "protocol_version": 1}

        @app.post("/api/v1/external-workers/heartbeat")
        async def heartbeat(request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            worker = self.workers.setdefault(str(body.get("worker_id")), {})
            worker.update(capabilities=body.get("capabilities", {}), last_seen=time.time())
            self.heartbeats.append(body)
            return {"accepted": True, "server_time": time.time(), "commands": list(self.commands)}

        @app.post("/api/v1/external-workers/jobs/offer")
        async def offer(request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            worker_id = str(body.get("worker_id") or "")
            limit = max(0, min(4, int(body.get("slots_available") or 0)))
            room = {False: body.get("ordinary_slots_available", limit), True: body.get("migration_slots_available", 0)}
            rows = []
            if limit:
                async with self._lock:
                    for job in self.jobs.values():
                        kind = bool(job.get("migration"))
                        if job["status"] not in {"QUEUED", "OFFERED"} or not room[kind]:
                            continue
                        prior_offer = self.offers.get(str(job.get("offer_id") or ""))
                        if prior_offer and prior_offer["expires_at"] > time.time():
                            continue
                        if job.get("offer_id"):
                            self.offers.pop(str(job["offer_id"]), None)
                            job["offer_id"] = None
                            job["status"] = "QUEUED"
                        room[kind] -= 1
                        offer_id = str(uuid4())
                        job["offer_id"] = offer_id
                        job["status"] = "OFFERED"
                        job["events"].append({"stage": "OFFERED", "at": time.time()})
                        self.offers[offer_id] = {"job_id": job["job_id"], "worker_id": worker_id,
                                                 "expires_at": time.time() + 30}
                        # No source URL, Telegram access details, or upload
                        # authorization is sent before the atomic claim.
                        rows.append({"offer_id": offer_id, "job_id": job["job_id"],
                                     "protocol_version": 1, "processing_contract_version": 1,
                                     "processing": job["processing"], "source_type": job["source"].get("type"),
                                     "source_size_bytes": job["source"].get("size_bytes"),
                                     "source_mime_type": job["source"].get("mime_type"),
                                     "file_name": job["source"].get("file_name"),
                                     "storage_target": job["storage_target"], "priority": 10,
                                     "limits": {"max_source_bytes": job["max_source_bytes"]},
                                     "metadata": job["metadata"],
                                     "execution_requirements": {"minimum_ram_bytes": 256 * 1024 * 1024}})
                        if len(rows) >= limit:
                            break
            return {"offers": rows, "server_time": time.time()}

        @app.post("/api/v1/external-workers/jobs/claim")
        async def claim(request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            offer_id, worker_id = str(body.get("offer_id") or ""), str(body.get("worker_id") or "")
            async with self._lock:
                row = self.offers.get(offer_id)
                if not row or row["worker_id"] != worker_id or row["expires_at"] < time.time():
                    raise HTTPException(409, detail={"code": "OFFER_EXPIRED", "message": "Offer is no longer claimable"})
                job = job_for(row["job_id"])
                if job["status"] != "OFFERED":
                    raise HTTPException(409, detail={"code": "ALREADY_CLAIMED", "message": "Job is no longer queued"})
                job.update(status="CLAIMED", worker_id=worker_id, attempt_id=str(uuid4()), lease_id=str(uuid4()),
                           lease_expires_at=time.time() + self.lease_seconds, offer_id=None, validated=False,
                           attempts=job["attempts"] + 1, upload_id=None, object_key=None)
                self.offers.pop(offer_id, None)
                job["events"].append({"stage": "CLAIMED", "at": time.time()})
                capable = (self.workers.get(worker_id, {}).get("capabilities", {}).get("storage_migration") or {})
                extra = {"purpose": "storage_migration"} if job.get("migration") else {}
                if extra and capable.get("streaming"):
                    job["source_identity"] = hashlib.sha256(job["source"]["url"].encode()).hexdigest()
                    extra["stream_upload"] = {"version": 1, "source_identity": job["source_identity"]}
                return {"job": {**extra, "job_id": job["job_id"], "portal_source_id": job["portal_source_id"],
                                 "worker_id": worker_id, "attempt_id": job["attempt_id"], "lease_id": job["lease_id"],
                                 "lease_expires_at": job["lease_expires_at"], "source": job["source"],
                                 "processing": job["processing"], "storage": {"target": job["storage_target"]},
                                 "metadata": job["metadata"], "limits": {"max_source_bytes": job["max_source_bytes"]},
                                 "priority": 10, "creator_processing_restrictions": {}}}

        @app.post("/api/v1/external-workers/jobs/{job_id}/renew")
        async def renew(job_id: str, request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            job = job_for(job_id)
            self._assert_owner(job, body)
            if job["status"] in {"COMPLETED", "FAILED", "CANCELLED"}:
                raise HTTPException(409, detail={"code": "LEASE_TERMINAL", "message": "Job is terminal"})
            if float(job.get("lease_expires_at") or 0) <= time.time():
                raise HTTPException(409, detail={"code": "STALE_LEASE", "message": "Lease has expired"})
            job["lease_expires_at"] = time.time() + self.lease_seconds
            return {"renewed": True, "lease_expires_at": job["lease_expires_at"],
                    "cancel_requested": job["cancel_requested"]}

        @app.post("/api/v1/external-workers/jobs/{job_id}/progress")
        async def progress(job_id: str, request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            job = job_for(job_id)
            self._assert_owner(job, body)
            if float(job.get("lease_expires_at") or 0) <= time.time():
                raise HTTPException(409, detail={"code": "STALE_LEASE", "message": "Lease has expired"})
            stage = str(body.get("stage") or "")
            job["events"].append({"stage": stage, "percent": body.get("percent"), "at": time.time(),
                                  "data": body.get("data", {})})
            job["status"] = stage
            # Same gate as TeleTyde: only an explicit pass unlocks the upload, and
            # any earlier stage closes it again.
            passed = (body.get("data") or {}).get("validation_passed")
            if stage == "VALIDATING":
                job["validated"] = body.get("percent") == 100 or passed is True
            elif stage in {"UPLOADING", "VERIFYING", "AWAITING_ACKNOWLEDGEMENT"}:
                job["validated"] = job["validated"] or passed is True
            elif stage != "COMPLETED":
                job["validated"] = False
            return {"accepted": True, "sequence": len(job["events"])}

        @app.post("/api/v1/external-workers/jobs/{job_id}/upload-intent")
        async def upload_intent(job_id: str, request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            job = job_for(job_id)
            self._assert_owner(job, body)
            if float(job.get("lease_expires_at") or 0) <= time.time():
                raise HTTPException(409, detail={"code": "STALE_LEASE", "message": "Lease has expired"})
            if job["cancel_requested"]:
                raise HTTPException(409, detail={"code": "CANCEL_REQUESTED", "message": "Job was cancelled"})
            if not job["validated"]:
                raise HTTPException(409, detail={"code": "VALIDATION_REQUIRED",
                                                 "message": "Report output validation before requesting an upload."})
            if (job["processing"].get("mode") in {"direct_transfer", "keep_original"}
                    and body.get("file_size_bytes") != job["source"].get("size_bytes")):
                raise HTTPException(422, detail={"code": "INVALID_REQUEST",
                                                 "message": "Original bytes must retain the declared source size."})
            attempt = str(body.get("attempt_id"))
            upload_id = job.get("upload_id") or str(uuid4())
            key = job.get("object_key") or f"localtyde/{job_id}/{attempt}/{body.get('file_name', 'output.mp4')}"
            part_size = max(5 * 1024 * 1024, int(body.get("part_size_bytes") or 32 * 1024 * 1024))
            size = max(1, int(body.get("file_size_bytes") or 0))
            count = (size + part_size - 1) // part_size
            # Mock endpoints are intentionally isolated under this ASGI app.
            base = str(request.base_url).rstrip("/")
            parts = [{"part_number": number, "url": f"{base}/mock-storage/{upload_id}/{number}"}
                     for number in range(1, count + 1)]
            job["upload_id"], job["object_key"] = upload_id, key
            job["upload_meta"] = {k: body.get(k) for k in ("file_size_bytes", "sha256", "mime_type", "file_name")}
            self.uploads.setdefault(upload_id, {"job_id": job_id, "attempt_id": attempt,
                                                "parts": {}, "object_key": key})
            return {"upload": {"target": job["storage_target"], "object_key": key, "upload_id": upload_id,
                                "part_size_bytes": part_size, "parts": parts, "expires_at": time.time() + 600,
                                "mode": "mock_multipart"}}

        @app.post("/api/v1/external-workers/jobs/{job_id}/stream-intent")
        async def stream_intent(job_id: str, request: Request, authorization: str | None = Header(default=None)):
            """One-pass upload: parts are signed before the whole-file digest exists."""
            await auth(authorization)
            body = await request.json()
            job = job_for(job_id)
            self._assert_owner(job, body)
            if float(job.get("lease_expires_at") or 0) <= time.time():
                raise HTTPException(409, detail={"code": "STALE_LEASE", "message": "Lease has expired"})
            source = job["source"]
            if (not job.get("source_identity") or body["source_identity"] != job["source_identity"]
                    or (body["file_size_bytes"], body["file_name"], body["mime_type"], body["storage_target"])
                    != (source["size_bytes"], source["file_name"], source["mime_type"], job["storage_target"])
                    or not 1 <= len(body["part_numbers"]) <= 32):
                raise HTTPException(422, detail={"code": "INVALID_REQUEST", "message": "The stream must match the claimed original."})
            self.stream_requests.append(body)
            upload_id = job.get("upload_id") or str(uuid4())
            key = job.get("object_key") or f"localtyde/{job_id}/{body['attempt_id']}/{body['file_name']}"
            job["upload_id"], job["object_key"] = upload_id, key
            upload = self.uploads.setdefault(upload_id, {"job_id": job_id, "attempt_id": body["attempt_id"],
                                                         "parts": {}, "object_key": key})
            stored = sorted(set(body["completed_part_numbers"]) & set(upload["parts"]))
            base = str(request.base_url).rstrip("/")
            return {"upload": {"target": job["storage_target"], "object_key": key, "upload_id": upload_id,
                               "part_size_bytes": body["part_size_bytes"], "expires_at": time.time() + 60,
                               "stored_part_numbers": stored, "mode": "mock_multipart",
                               "parts": [{"part_number": number, "url": f"{base}/mock-storage/{upload_id}/{number}"}
                                         for number in sorted(set(body["part_numbers"]) - set(stored))]}}

        @app.put("/mock-storage/{upload_id}/{part_number}")
        async def mock_storage_put(upload_id: str, part_number: int, request: Request):
            upload = self.uploads.get(upload_id)
            if not upload:
                raise HTTPException(404, "Unknown mock upload")
            data = await request.body()
            if not data:
                raise HTTPException(400, "Empty multipart part")
            upload["parts"][part_number] = data
            etag = hashlib.md5(data).hexdigest()  # ETag is mock part metadata only, never file SHA-256.
            return JSONResponse({"accepted": True}, headers={"ETag": f'"{etag}"'})

        @app.post("/api/v1/external-workers/jobs/{job_id}/complete")
        async def complete(job_id: str, request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            job = job_for(job_id)
            self._assert_owner(job, body)
            if job["status"] == "COMPLETED":
                return {"acknowledged": True, "status": "COMPLETED", "duplicate": True,
                        "job_id": job_id, "attempt_id": job["attempt_id"],
                        "storage_verified": True, "verified_sha256": job["verified_sha256"]}
            if float(job.get("lease_expires_at") or 0) <= time.time():
                raise HTTPException(409, detail={"code": "STALE_LEASE", "message": "Lease has expired"})
            if self.verify_failures:
                self.verify_failures -= 1
                raise HTTPException(503, detail={"code": "STORAGE_PENDING", "message": "Waiting for object verification."})
            if job.get("migration") and not job["validated"]:
                raise HTTPException(409, detail={"code": "VALIDATION_REQUIRED", "message": "Report validation first."})
            upload_id = str(body.get("upload_id") or "")
            upload = self.uploads.get(upload_id)
            if not upload or upload["job_id"] != job_id:
                raise HTTPException(409, detail={"code": "UPLOAD_NOT_FOUND", "message": "Upload was not issued for this job"})
            chunks = [upload["parts"].get(int(part["part_number"])) for part in body.get("parts", [])]
            if not chunks or any(chunk is None for chunk in chunks):
                raise HTTPException(409, detail={"code": "UPLOAD_INCOMPLETE", "message": "One or more multipart parts are missing"})
            output = self.storage_dir / (hashlib.sha256(upload["object_key"].encode()).hexdigest() + ".object")
            output.write_bytes(b"".join(chunks))
            digest = hashlib.sha256(output.read_bytes()).hexdigest()
            if output.stat().st_size != int(body.get("file_size_bytes") or -1) or digest != body.get("sha256"):
                output.unlink(missing_ok=True)
                raise HTTPException(422, detail={"code": "STORAGE_VERIFICATION_FAILED", "message": "Object size or SHA-256 did not verify"})
            job.update(status="COMPLETED", completion=body, object_path=str(output),
                       verified_sha256=digest, verified_size=output.stat().st_size)
            job["events"].append({"stage": "COMPLETED", "at": time.time()})
            return {"acknowledged": True, "status": "COMPLETED", "duplicate": False,
                    "job_id": job_id, "attempt_id": job["attempt_id"],
                    "storage_verified": True, "verified_sha256": digest}

        @app.post("/api/v1/external-workers/jobs/{job_id}/fail")
        async def fail(job_id: str, request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            job = job_for(job_id)
            self._assert_owner(job, body)
            retry = body.get("retryable") is True and job["attempts"] < 3
            job.update(status="QUEUED" if retry else "FAILED", error=body)
            return {"accepted": True, "requeued": retry, "status": job["status"]}

        @app.post("/api/telescope/jobs/{job_id}/retry", status_code=202)
        async def retry(job_id: str):
            job = self.jobs.get(job_id)
            if not job or job["status"] not in {"FAILED", "CANCELLED"}:
                raise HTTPException(409, detail="Only failed or cancelled Telescope jobs can be retried.")
            job.update(status="QUEUED", error=None)
            return {"accepted": True, "job_id": job_id, "status": "queued"}

        @app.post("/api/v1/external-workers/jobs/{job_id}/release")
        async def release(job_id: str, request: Request, authorization: str | None = Header(default=None)):
            await auth(authorization)
            body = await request.json()
            job = job_for(job_id)
            self._assert_owner(job, body)
            if job["status"] == "COMPLETED":
                return {"accepted": True, "status": "COMPLETED"}
            job.update(status="QUEUED", worker_id=None, attempt_id=None, lease_id=None, lease_expires_at=None)
            return {"accepted": True, "status": "QUEUED"}

        @app.get("/api/v1/external-workers/jobs/{job_id}/status")
        async def status(job_id: str, worker_id: str, attempt_id: str, lease_id: str,
                         authorization: str | None = Header(default=None)):
            await auth(authorization)
            job = job_for(job_id)
            self._assert_owner(job, {"worker_id": worker_id, "attempt_id": attempt_id, "lease_id": lease_id})
            return {"job_id": job_id, "attempt_id": attempt_id, "lease_id": lease_id,
                    "status": "LEASE_EXPIRED" if float(job.get("lease_expires_at") or 0) <= time.time() and job["status"] not in {"COMPLETED", "FAILED", "CANCELLED"} else job["status"],
                    "cancel_requested": job["cancel_requested"],
                    "lease_expires_at": job["lease_expires_at"]}

    @staticmethod
    def _assert_owner(job: dict, body: dict) -> None:
        if (str(body.get("worker_id")) != str(job.get("worker_id"))
                or str(body.get("attempt_id")) != str(job.get("attempt_id"))
                or str(body.get("lease_id")) != str(job.get("lease_id"))):
            raise HTTPException(409, detail={"code": "STALE_LEASE", "message": "Worker no longer owns the job"})
