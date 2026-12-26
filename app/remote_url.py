"""Safe, bounded HTTP video-source discovery and acquisition for Telescope.

This module deliberately owns HTTP URL handling instead of accepting a URL in a
shell command.  It validates every redirect target, rejects non-public network
addresses, probes a very small prefix before transfer, and supports a resume
offset only when the origin actually honours a byte-range request.
"""
from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
import ipaddress
import re
import socket
from typing import AsyncIterator
from urllib.parse import unquote, urljoin, urlsplit

import httpx

from app.filename import storage_safe_filename


class RemoteUrlError(RuntimeError):
    """A remote URL is invalid, unsafe, or not a downloadable media object."""


class RemoteUrlRetryableError(RemoteUrlError):
    """A transient origin/network problem which Telescope may retry."""


class RemoteUrlChangedError(RemoteUrlError):
    """A resumed request no longer identifies the same remote object."""


@dataclass(frozen=True, slots=True)
class RemoteSourceProbe:
    final_url: str
    content_length: int | None
    content_type: str
    accept_ranges: bool
    etag: str | None
    last_modified: str | None
    file_name: str

    def metadata(self) -> dict:
        return asdict(self)


class RemoteUrlClient:
    """Public-HTTP-only URL client with manual, checked redirects.

    DNS is resolved immediately before each request/redirect.  Deployments
    should additionally deny RFC1918/link-local egress at the host firewall;
    that is the final network layer against DNS rebinding.
    """

    _REDIRECTS = {301, 302, 303, 307, 308}
    _RETRYABLE = {408, 425, 429, 500, 502, 503, 504}
    _HTML_PREFIXES = (b"<!doctype html", b"<html", b"<head", b"#extm3u")

    def __init__(self, settings) -> None:
        self.settings = settings
        self.max_redirects = max(0, int(getattr(settings, "telescope_remote_max_redirects", 5)))
        self.probe_bytes = max(1024, min(1024 * 1024, int(getattr(settings, "telescope_remote_probe_bytes", 65536))))
        self.chunk_size = max(64 * 1024, int(getattr(settings, "telescope_remote_chunk_size", 1024 * 1024)))
        timeout = httpx.Timeout(
            connect=max(1, float(getattr(settings, "telescope_remote_connect_timeout_seconds", 30))),
            read=max(5, float(getattr(settings, "telescope_remote_idle_timeout_seconds", 120))),
            write=max(5, float(getattr(settings, "telescope_remote_idle_timeout_seconds", 120))),
            pool=max(1, float(getattr(settings, "telescope_remote_connect_timeout_seconds", 30))),
        )
        self.client = httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=False,
            headers={"User-Agent": "NaraBox-Telescope/1.0", "Accept": "video/*,application/octet-stream;q=0.8,*/*;q=0.1"},
        )

    async def aclose(self) -> None:
        await self.client.aclose()

    async def validate_url(self, url: str) -> str:
        """Validate syntax and the current DNS answers without downloading."""
        normalized = self._normalize_url(url)
        await self._assert_public_host(urlsplit(normalized).hostname or "")
        return normalized

    async def inspect(self, url: str) -> RemoteSourceProbe:
        """Collect advisory origin metadata while reading at most ``probe_bytes``."""
        normalized = await self.validate_url(url)
        head_headers: httpx.Headers | None = None
        final_url = normalized
        try:
            response, final_url = await self._open("HEAD", normalized)
            try:
                if 200 <= response.status_code < 400:
                    head_headers = response.headers
            finally:
                await response.aclose()
        except RemoteUrlError:
            # A surprisingly large number of media origins do not implement
            # HEAD.  The bounded range probe below is authoritative instead.
            pass

        response, final_url = await self._open(
            "GET",
            final_url,
            headers={"Range": f"bytes=0-{self.probe_bytes - 1}", "Accept-Encoding": "identity"},
        )
        try:
            self._raise_for_status(response)
            prefix = bytearray()
            async for chunk in response.aiter_bytes(self.probe_bytes):
                prefix.extend(chunk)
                if len(prefix) >= self.probe_bytes:
                    break
            headers = response.headers
        finally:
            await response.aclose()

        content_type = self._content_type(headers.get("content-type") or (head_headers.get("content-type") if head_headers else ""))
        self._assert_media_response(content_type, bytes(prefix), final_url)
        content_length = self._total_length(headers, head_headers)
        accept_ranges = response.status_code == 206 or "bytes" in (headers.get("accept-ranges") or "").lower()
        return RemoteSourceProbe(
            final_url=final_url,
            content_length=content_length,
            content_type=content_type or "application/octet-stream",
            accept_ranges=accept_ranges,
            etag=(headers.get("etag") or (head_headers.get("etag") if head_headers else None)),
            last_modified=(headers.get("last-modified") or (head_headers.get("last-modified") if head_headers else None)),
            file_name=self._filename(headers.get("content-disposition") or (head_headers.get("content-disposition") if head_headers else ""), final_url),
        )

    async def iter_bytes(self, probe: RemoteSourceProbe, *, offset: int = 0) -> AsyncIterator[bytes]:
        """Yield source bytes, enforcing safe redirect/resume semantics."""
        headers = {"Accept-Encoding": "identity"}
        if offset:
            if not probe.accept_ranges:
                raise RemoteUrlChangedError("The origin does not support byte-range resume; restart this transfer from zero.")
            headers["Range"] = f"bytes={offset}-"
        response, final_url = await self._open("GET", probe.final_url, headers=headers)
        try:
            self._raise_for_status(response)
            if offset:
                if response.status_code != 206:
                    raise RemoteUrlChangedError("The origin ignored the resume range; restart this transfer from zero.")
                self._assert_content_range(response.headers.get("content-range"), offset, probe.content_length)
            if final_url != probe.final_url:
                # Redirects are permitted only after their new target was
                # checked. Persist the final URL after the stream succeeds.
                await self.validate_url(final_url)
            if probe.etag and response.headers.get("etag") and response.headers.get("etag") != probe.etag:
                raise RemoteUrlChangedError("The source ETag changed during transfer; refusing to combine different objects.")
            if probe.last_modified and response.headers.get("last-modified") and response.headers.get("last-modified") != probe.last_modified:
                raise RemoteUrlChangedError("The source modification time changed during transfer; refusing to combine different objects.")
            seen = 0
            async for chunk in response.aiter_bytes(self.chunk_size):
                if not chunk:
                    continue
                if seen == 0:
                    self._assert_media_response(self._content_type(response.headers.get("content-type") or probe.content_type), chunk[: self.probe_bytes], final_url)
                seen += len(chunk)
                yield chunk
        except httpx.TimeoutException as exc:
            raise RemoteUrlRetryableError("Remote source timed out while transferring bytes.") from exc
        except httpx.TransportError as exc:
            raise RemoteUrlRetryableError("Remote source connection failed while transferring bytes.") from exc
        finally:
            await response.aclose()

    async def _open(self, method: str, url: str, *, headers: dict[str, str] | None = None) -> tuple[httpx.Response, str]:
        current = await self.validate_url(url)
        request_headers = headers or {}
        for _ in range(self.max_redirects + 1):
            try:
                request = self.client.build_request(method, current, headers=request_headers)
                response = await self.client.send(request, stream=True)
            except httpx.TimeoutException as exc:
                raise RemoteUrlRetryableError("Remote source connection timed out.") from exc
            except httpx.TransportError as exc:
                raise RemoteUrlRetryableError("Remote source connection failed.") from exc
            if response.status_code not in self._REDIRECTS:
                return response, current
            location = response.headers.get("location")
            await response.aclose()
            if not location:
                raise RemoteUrlError("Remote source returned a redirect without a Location header.")
            current = await self.validate_url(urljoin(current, location))
        raise RemoteUrlError(f"Remote source exceeded the redirect limit ({self.max_redirects}).")

    async def _assert_public_host(self, host: str) -> None:
        host = host.strip().rstrip(".").lower()
        if not host or host == "localhost" or host.endswith(".localhost") or host in {"metadata.google.internal", "metadata"}:
            raise RemoteUrlError("Remote source host is not publicly routable.")
        try:
            ip = ipaddress.ip_address(host)
            addresses = [ip]
        except ValueError:
            try:
                rows = await asyncio.to_thread(socket.getaddrinfo, host, None, type=socket.SOCK_STREAM)
            except socket.gaierror as exc:
                raise RemoteUrlError("Remote source hostname could not be resolved.") from exc
            addresses = []
            for row in rows:
                try:
                    addresses.append(ipaddress.ip_address(row[4][0]))
                except ValueError:
                    continue
        if not addresses or any(not self._is_public_address(address) for address in addresses):
            raise RemoteUrlError("Remote source resolves to a restricted network address.")

    @staticmethod
    def _is_public_address(address: ipaddress._BaseAddress) -> bool:
        # ``is_global`` covers loopback, RFC1918, link-local, multicast,
        # unspecified, documentation, IPv4-mapped IPv6, and unique-local
        # addresses on supported Python versions.
        return address.is_global

    @staticmethod
    def _normalize_url(url: str) -> str:
        value = str(url or "").strip()
        try:
            parsed = urlsplit(value)
        except ValueError as exc:
            raise RemoteUrlError("Remote source URL is malformed.") from exc
        if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
            raise RemoteUrlError("Remote source must be an absolute HTTP or HTTPS URL.")
        if parsed.username is not None or parsed.password is not None:
            raise RemoteUrlError("Remote source URLs with embedded credentials are not accepted.")
        if len(value) > 4096:
            raise RemoteUrlError("Remote source URL is too long.")
        return value

    @classmethod
    def _raise_for_status(cls, response: httpx.Response) -> None:
        if 200 <= response.status_code < 300:
            return
        if response.status_code in cls._RETRYABLE:
            raise RemoteUrlRetryableError(f"Remote source returned HTTP {response.status_code}; it will be retried.")
        raise RemoteUrlError(f"Remote source returned HTTP {response.status_code}.")

    @staticmethod
    def _content_type(value: str) -> str:
        return value.split(";", 1)[0].strip().lower()

    @classmethod
    def _assert_media_response(cls, content_type: str, prefix: bytes, url: str) -> None:
        lowered = prefix.lstrip().lower()
        if lowered.startswith(cls._HTML_PREFIXES) or content_type in {"text/html", "application/xhtml+xml", "application/vnd.apple.mpegurl"}:
            raise RemoteUrlError("Remote source returned an HTML page or streaming manifest, not a downloadable video file.")
        suffix = urlsplit(url).path.lower()
        conventional = suffix.endswith((".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".mpeg", ".mpg", ".ts", ".m2ts"))
        if content_type and not (content_type.startswith("video/") or content_type in {"application/octet-stream", "application/mp4", "binary/octet-stream"}) and not conventional:
            raise RemoteUrlError(f"Remote source content type [{content_type}] is not a supported video download.")

    @staticmethod
    def _total_length(headers: httpx.Headers, head_headers: httpx.Headers | None) -> int | None:
        content_range = headers.get("content-range") or ""
        match = re.search(r"/([0-9]+)$", content_range)
        if match:
            return int(match.group(1))
        for value in (headers.get("content-length"), head_headers.get("content-length") if head_headers else None):
            try:
                if value is not None and int(value) >= 0:
                    return int(value)
            except ValueError:
                continue
        return None

    @staticmethod
    def _assert_content_range(value: str | None, offset: int, total: int | None) -> None:
        match = re.fullmatch(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", (value or "").strip(), re.I)
        if not match or int(match.group(1)) != offset:
            raise RemoteUrlChangedError("Remote source returned an invalid Content-Range for the resumed transfer.")
        if total is not None and match.group(3) != "*" and int(match.group(3)) != total:
            raise RemoteUrlChangedError("Remote source length changed before resume; refusing to combine different objects.")

    @staticmethod
    def _filename(content_disposition: str, url: str) -> str:
        match = re.search(r"filename\*?=(?:UTF-8''|\")?([^;\"]+)", content_disposition or "", re.I)
        raw = unquote(match.group(1).strip().strip("'\"")) if match else unquote(urlsplit(url).path.rsplit("/", 1)[-1])
        return storage_safe_filename(raw or "remote-video.mp4")
