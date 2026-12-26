"""One operator account for the worker monitor. No third-party session store."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time

SESSION_SECONDS = 12 * 3600
COST = 2 ** 14


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _raw(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def hash_password(password: str) -> str:
    # No "$" separators: hosting panels expand those inside values.
    salt = secrets.token_bytes(16)
    return f"scrypt:{COST}:{_b64(salt)}:{_b64(hashlib.scrypt(password.encode(), salt=salt, n=COST, r=8, p=1))}"


def valid_hash(stored: str | None) -> bool:
    try:
        scheme, cost, salt, digest = (stored or "").split(":")
        return scheme == "scrypt" and int(cost) >= 2 ** 14 and len(_raw(salt)) >= 16 and len(_raw(digest)) == 64
    except ValueError:
        return False


def check_password(password: str, stored: str) -> bool:
    _, cost, salt, digest = stored.split(":")
    supplied = hashlib.scrypt(password.encode(), salt=_raw(salt), n=int(cost), r=8, p=1)
    return hmac.compare_digest(supplied, _raw(digest))


class Sessions:
    """Signed cookies that survive a redeploy. Signing out ends every session."""

    def __init__(self, secret: str, state):
        self.key, self.state = secret.encode(), state

    def _sign(self, body: str) -> str:
        return _b64(hmac.new(self.key, body.encode(), hashlib.sha256).digest())

    def _epoch(self) -> int:
        return int(self.state.get_setting("session_epoch", 0))

    def issue(self) -> str:
        body = _b64(json.dumps({"exp": int(time.time()) + SESSION_SECONDS, "epoch": self._epoch(),
                                "id": secrets.token_urlsafe(16)}).encode())
        return f"{body}.{self._sign(body)}"

    def valid(self, cookie: str | None) -> bool:
        body, _, signature = (cookie or "").partition(".")
        if not body or not hmac.compare_digest(self._sign(body).encode(), signature.encode()):
            return False
        try:
            data = json.loads(_raw(body))
            return data["exp"] > time.time() and data["epoch"] == self._epoch()
        except (ValueError, KeyError, TypeError):
            return False

    def csrf(self, cookie: str) -> str:
        """Bound to one session, and useless without its HttpOnly cookie."""
        return _b64(hmac.new(self.key, b"csrf:" + cookie.encode(), hashlib.sha256).digest())

    def end_all(self) -> None:
        self.state.set_setting("session_epoch", self._epoch() + 1)


class Throttle:
    """Slow down password guessing from one address without locking out the others."""

    def __init__(self, attempts: int = 5, seconds: int = 900):
        self.attempts, self.seconds = attempts, seconds
        self.failures: dict[str, list[float]] = {}

    def wait(self, address: str) -> int:
        now = time.monotonic()
        recent = [at for at in self.failures.get(address, []) if now - at < self.seconds]
        if recent:
            self.failures[address] = recent
        else:
            self.failures.pop(address, None)
        return int(self.seconds - (now - recent[0])) + 1 if len(recent) >= self.attempts else 0

    def failed(self, address: str) -> None:
        if len(self.failures) > 5000:
            self.failures.clear()
        self.failures.setdefault(address, []).append(time.monotonic())

    def clear(self, address: str) -> None:
        self.failures.pop(address, None)
