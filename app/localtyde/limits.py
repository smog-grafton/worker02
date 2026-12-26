from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager


class AdjustableLimiter:
    """Async limiter whose bound can change while work is in flight. Zero admits nothing."""
    def __init__(self, limit: int):
        self.limit = max(0, int(limit))
        self.active = 0
        self.condition = asyncio.Condition()

    @asynccontextmanager
    async def slot(self):
        async with self.condition:
            await self.condition.wait_for(lambda: self.active < self.limit)
            self.active += 1
        try:
            yield
        finally:
            async with self.condition:
                self.active -= 1
                self.condition.notify_all()

    async def set_limit(self, value: int) -> None:
        async with self.condition:
            self.limit = max(0, int(value))
            self.condition.notify_all()
