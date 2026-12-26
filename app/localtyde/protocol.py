from __future__ import annotations

import json
from uuid import uuid4
from typing import Any

import httpx

from app.localtyde import PROTOCOL_VERSION, WORKER_VERSION


class CoordinatorError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None, code: str | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.code = code


class CoordinatorClient:
    """Versioned outbound-only TeleTyde external-worker client."""

    def __init__(self, base_url: str, worker_id: str, token: str | None, *, display_name: str | None = None,
                 timeout: float = 30, client: httpx.AsyncClient | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.worker_id = worker_id
        self.token = token
        self.display_name = display_name or worker_id
        # A restarted worker may register different capabilities under the same ID.
        self._session = uuid4().hex
        headers = {"Accept": "application/json", "Content-Type": "application/json",
                   "X-LocalTyde-Protocol-Version": str(PROTOCOL_VERSION),
                   "User-Agent": f"TydeWorker/{WORKER_VERSION}"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self.client = client or httpx.AsyncClient(base_url=self.base_url, headers=headers,
                                                  timeout=httpx.Timeout(timeout, connect=min(timeout, 10)),
                                                  follow_redirects=False)
        self._owns_client = client is None
        self._renew_sequence = 0

    async def aclose(self) -> None:
        if self._owns_client:
            await self.client.aclose()

    async def register(self, capabilities: dict) -> dict:
        return await self._request("POST", "/api/v1/external-workers/register", {
            "worker_id": self.worker_id, "display_name": self.display_name,
            "protocol_version": PROTOCOL_VERSION, "worker_version": WORKER_VERSION, "capabilities": capabilities,
        }, idempotency_key=f"register:{uuid4().hex}")

    async def heartbeat(self, capabilities: dict, active_jobs: list[dict]) -> dict:
        return await self._request("POST", "/api/v1/external-workers/heartbeat", {
            "worker_id": self.worker_id, "protocol_version": PROTOCOL_VERSION,
            "capabilities": capabilities, "active_jobs": active_jobs,
        })

    async def offer(self, capabilities: dict, slots_available: int, *, excluded_job_ids: list[str] | None = None,
                    ordinary_slots: int | None = None, migration_slots: int = 0) -> list[dict]:
        if slots_available <= 0:
            return []
        response = await self._request("POST", "/api/v1/external-workers/jobs/offer", {
            "worker_id": self.worker_id, "protocol_version": PROTOCOL_VERSION,
            "supported_contract_versions": [1], "slots_available": slots_available,
            "capabilities": capabilities, "exclude_job_ids": excluded_job_ids or [],
            # Coordinators without storage migration never see these fields.
            **({"ordinary_slots_available": ordinary_slots, "migration_slots_available": migration_slots}
               if ordinary_slots is not None else {}),
        })
        offers = response.get("offers", [])
        if not isinstance(offers, list):
            raise CoordinatorError("Coordinator returned a malformed offers list", code="INVALID_RESPONSE")
        return [offer for offer in offers if isinstance(offer, dict)]

    async def claim(self, offer: dict) -> dict:
        offer_id = str(offer.get("offer_id") or "")
        if not offer_id:
            raise CoordinatorError("Job offer has no offer_id", code="INVALID_OFFER")
        response = await self._request("POST", "/api/v1/external-workers/jobs/claim", {
            "worker_id": self.worker_id, "offer_id": offer_id,
            "idempotency_key": f"{self.worker_id}:{offer_id}",
        }, idempotency_key=f"claim:{self.worker_id}:{offer_id}")
        job = response.get("job")
        if not isinstance(job, dict):
            raise CoordinatorError("Coordinator claim response omitted the job", code="INVALID_RESPONSE")
        return job

    async def renew(self, job_id: str, *, attempt_id: str, lease_id: str) -> dict:
        self._renew_sequence += 1
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/renew", {
            "worker_id": self.worker_id, "attempt_id": attempt_id, "lease_id": lease_id,
        }, idempotency_key=f"renew:{attempt_id}:{self._session}:{self._renew_sequence}")

    async def progress(self, job_id: str, payload: dict) -> dict:
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/progress", payload,
                                   idempotency_key=f"progress:{payload.get('attempt_id')}:{payload.get('sequence', 0)}")

    async def upload_intent(self, job_id: str, payload: dict, *, idempotency_key: str) -> dict:
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/upload-intent", payload,
                                   idempotency_key=idempotency_key)

    async def stream_intent(self, job_id: str, payload: dict, *, idempotency_key: str) -> dict:
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/stream-intent", payload,
                                   idempotency_key=idempotency_key)

    async def complete(self, job_id: str, payload: dict) -> dict:
        # The coordinator reads the whole stored object before it answers.
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/complete", payload,
                                   idempotency_key=f"complete:{payload.get('attempt_id')}", timeout=900)

    async def fail(self, job_id: str, payload: dict) -> dict:
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/fail", payload,
                                   idempotency_key=f"fail:{payload.get('attempt_id')}:{payload.get('error_code', 'worker_error')}")

    async def release(self, job_id: str, payload: dict) -> dict:
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/release", payload,
                                   idempotency_key=f"release:{payload.get('attempt_id')}")

    async def status(self, job_id: str, *, attempt_id: str, lease_id: str) -> dict:
        return await self._request("GET", f"/api/v1/external-workers/jobs/{job_id}/status",
                                   params={"worker_id": self.worker_id, "attempt_id": attempt_id, "lease_id": lease_id})

    async def requeue(self, job_id: str) -> dict:
        """Put a failed job back in TeleTyde's queue. This is the same operator
        route as the dashboard's Retry button: a worker lease ends with its
        attempt, so protocol v1 has no way to reopen one."""
        return await self._request("POST", f"/api/telescope/jobs/{job_id}/retry")

    async def reconcile(self, job_id: str, payload: dict) -> dict:
        return await self._request("POST", f"/api/v1/external-workers/jobs/{job_id}/release", payload,
                                   idempotency_key=f"reconcile:{payload.get('attempt_id')}")

    async def _request(self, method: str, path: str, payload: dict | None = None,
                       *, params: dict | None = None, idempotency_key: str | None = None,
                       timeout: float | None = None) -> dict:
        headers = {"X-LocalTyde-Protocol-Version": str(PROTOCOL_VERSION)}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        try:
            options = {"timeout": httpx.Timeout(timeout, connect=10)} if timeout else {}
            response = await self.client.request(method, path, json=payload, params=params, headers=headers, **options)
        except httpx.HTTPError as exc:
            raise CoordinatorError(f"Coordinator transport failed: {type(exc).__name__}") from exc
        try:
            data = response.json() if response.content else {}
        except (json.JSONDecodeError, ValueError):
            data = {}
        if not response.is_success:
            error = data.get("error", data.get("detail", {})) if isinstance(data, dict) else {}
            code = error.get("code") if isinstance(error, dict) else None
            message = error.get("message") if isinstance(error, dict) else error if isinstance(error, str) else None
            raise CoordinatorError(message or f"Coordinator returned HTTP {response.status_code}",
                                   status_code=response.status_code, code=code)
        if not isinstance(data, dict):
            raise CoordinatorError("Coordinator response must be a JSON object", code="INVALID_RESPONSE")
        return data
