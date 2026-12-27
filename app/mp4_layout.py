"""Read-only MP4 checks for byte-preserving transfers.

The walker sees every byte exactly once while it is being hashed and uploaded,
so a one-pass transfer can prove the file is a complete MP4 without staging it.
It never rewrites, remuxes or decodes the movie.

Two policies exist. "relaxed" accepts every playable video and only reports what
is unusual about it. "strict" also insists on a tidy layout and a known length.
Both refuse anything cut off, damaged, or without a video stream.
"""
from __future__ import annotations

from pathlib import Path
import struct

MIB = 1024 ** 2
HEAD_BYTES = 8 * MIB
MAX_INDEX_BYTES = 64 * MIB
POLICIES = ("relaxed", "strict")
# Older players' files may start with one of these instead of "ftyp".
FIRST_BOXES = {"ftyp", "styp", "wide", "free", "skip", "pnot", "moov", "mdat"}


class Mp4LayoutError(RuntimeError):
    """The bytes are not one complete MP4 file."""


def is_strict(metadata: dict | None) -> bool:
    """The Portal names the policy per job. Anything but "relaxed" is strict."""
    return (metadata or {}).get("validation_policy") != "relaxed"


class Mp4Layout:
    """Walk top-level boxes, optionally keeping the index in a sparse sample.

    The sample holds the start of the file and its whole ``moov`` index at the
    original offsets. ffprobe can read streams, duration and the first packets
    from it as if it were the full movie, for a few MiB of disk.
    """

    def __init__(self, size: int, sample: str | Path | None = None, *, strict: bool = True):
        self.size = int(size)
        self.strict = strict
        self.received = 0
        self.boxes: dict[str, tuple[int, int]] = {}
        self.brand: str | None = None
        self._end = 0
        self._header = bytearray()
        self._started = 0
        self._padding = False
        self._trailing = 0
        self._keep = [(0, HEAD_BYTES)]
        self._sample = open(sample, "w+b") if sample else None

    def feed(self, data: bytes) -> None:
        start, cursor = self.received, 0
        self.received += len(data)
        if self.received > self.size:
            raise Mp4LayoutError("The source sent more bytes than it declared.")
        if start == 0:
            self.brand = data[8:12].decode("latin-1").strip() or None
        while cursor < len(data) and not self._padding:
            position = start + cursor
            if not self._header and position < self._end:
                cursor += min(len(data) - cursor, self._end - position)
                continue
            if not self._header:
                self._started = position
            needed = 16 if self._header[:4] == b"\x00\x00\x00\x01" else 8
            piece = data[cursor:cursor + needed - len(self._header)]
            self._header += piece
            cursor += len(piece)
            if len(self._header) == needed and not (needed == 8 and self._header[:4] == b"\x00\x00\x00\x01"):
                self._open_box(bytes(self._header))
                self._header.clear()
        self._write(start, data)

    def _open_box(self, header: bytes) -> None:
        size, kind = struct.unpack(">I4s", header[:8])
        complete = {"moov", "mdat"} <= set(self.boxes)
        if size == 1:
            size = struct.unpack(">Q", header[8:])[0]
        elif size == 0:
            if kind == b"\0\0\0\0" and complete:
                # Harmless zero padding after a complete movie.
                self._end_here()
                return
            size = self.size - self._started
        name = kind.decode("latin-1")
        if not self.boxes and name not in ({"ftyp"} if self.strict else FIRST_BOXES):
            raise Mp4LayoutError("The source is not an MP4 file.")
        damaged = size < len(header) or not name.isprintable()
        if (damaged or self._started + size > self.size) and self._tolerates_after_film(name, complete):
            self._end_here()
            return
        if damaged:
            raise Mp4LayoutError("The MP4 structure is damaged.")
        if self._started + size > self.size:
            raise Mp4LayoutError("The MP4 is truncated: a section extends past the end of the file.")
        if name == "moov":
            if size > MAX_INDEX_BYTES:
                raise Mp4LayoutError("The MP4 index is too large to inspect safely.")
            # Include the first packets after a leading index.
            self._keep.append((self._started, self._started + size + HEAD_BYTES))
            if self._sample:
                self._sample.seek(self._started)
                self._sample.write(header)
        self.boxes.setdefault(name, (self._started, size))
        self._end = self._started + size

    def _tolerates_after_film(self, name: str, complete: bool) -> bool:
        """Leftovers after a whole film are harmless, and players ignore them.

        A fragmented film may continue after any box, so there a broken box means missing scenes.
        """
        return complete and not self.strict and "moof" not in self.boxes and name not in ("moov", "moof", "mdat")

    def _end_here(self) -> None:
        self._padding, self._trailing = True, self.size - self._started

    def _write(self, start: int, data: bytes) -> None:
        if not self._sample:
            return
        for low, high in self._keep:
            first, last = max(low, start), min(high, start + len(data), self.size)
            if first < last:
                self._sample.seek(first)
                self._sample.write(data[first - start:last - start])

    def finish(self) -> dict:
        if self.received != self.size:
            raise Mp4LayoutError(f"The source stopped at {self.received} of {self.size} bytes.")
        needed = {"ftyp", "moov", "mdat"} if self.strict else {"moov", "mdat"}
        if self._end > self.size or not needed <= set(self.boxes):
            raise Mp4LayoutError("The MP4 has no complete movie index and media data.")
        if self._sample:
            self._sample.truncate(self.size)
            self._sample.flush()
        return {
            "container": "mp4", "major_brand": self.brand,
            "fast_start": self.boxes["moov"][0] < self.boxes["mdat"][0],
            "index_offset": self.boxes["moov"][0], "index_bytes": self.boxes["moov"][1],
            "fragmented": "moof" in self.boxes, "trailing_bytes": self._trailing,
        }

    def close(self) -> None:
        if self._sample:
            self._sample.close()
            self._sample = None


def playable_video(probe, *, strict: bool = True) -> dict:
    """Reduce an ffprobe result to proof of a real, playable video stream.

    A relaxed check reports a size or length the file does not state as None.
    """
    video = probe.video
    sized = video is not None and (video.width or 0) > 0 and (video.height or 0) > 0
    if video is None or not video.codec or (strict and not sized):
        raise Mp4LayoutError("The file has no usable video stream.")
    duration = probe.duration_seconds or 0
    if strict and not 1 <= duration <= 86400:
        raise Mp4LayoutError("The file has no sensible duration.")
    return {
        "video_codec": video.codec, "width": video.width if sized else None, "height": video.height if sized else None,
        "duration_seconds": round(duration, 3) if duration > 0 else None, "audio_codec": probe.audio.codec if probe.audio else None,
        "audio_streams": len(probe.audio_streams),
    }
