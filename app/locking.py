"""Small non-blocking file lock shared by Windows and POSIX workers."""
from __future__ import annotations

import os
from pathlib import Path


class FileLock:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.handle = None
        self.acquired = False

    def acquire(self, *, blocking: bool = True) -> bool:
        if self.handle is not None:
            return self.acquired
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = self.path.open("a+b")
        if os.name == "nt":
            import msvcrt

            self.handle.seek(0, os.SEEK_END)
            if self.handle.tell() == 0:
                self.handle.write(b"\0")
                self.handle.flush()
            self.handle.seek(0)
            mode = msvcrt.LK_LOCK if blocking else msvcrt.LK_NBLCK
            try:
                msvcrt.locking(self.handle.fileno(), mode, 1)
            except OSError:
                self.handle.close()
                self.handle = None
                return False
        else:
            import fcntl

            mode = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
            try:
                fcntl.flock(self.handle.fileno(), mode)
            except BlockingIOError:
                self.handle.close()
                self.handle = None
                return False
        self.acquired = True
        return True

    def fileno(self) -> int:
        if self.handle is None:
            raise RuntimeError("Lock is not open")
        return self.handle.fileno()

    def close(self) -> None:
        self.release()

    def release(self) -> None:
        if self.handle is None:
            return
        try:
            if self.acquired:
                self.handle.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(self.handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
        finally:
            self.acquired = False
            self.handle.close()
            self.handle = None

    def __enter__(self):
        if not self.acquire():
            raise BlockingIOError(f"Lock is already held: {self.path}")
        return self

    def __exit__(self, *_exc) -> None:
        self.release()
