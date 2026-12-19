"""Client-side AIMD concurrency window. Uses HTTP outcomes only, never Kafka or PostgreSQL."""
import asyncio
from collections import deque
from time import perf_counter


class FeedbackWindow:
    def __init__(self, maximum):
        if maximum < 1:
            raise ValueError("The window must be positive")
        self.maximum = self.limit = maximum
        self.in_use = 0
        self.waiters = deque()
        self.next_cut = 0
        self.next_growth = perf_counter() + 0.1
        self.cuts = self.increases = 0
        self.minimum = maximum

    def _wake(self):
        while self.waiters and self.in_use < self.limit:
            waiter = self.waiters.popleft()
            if not waiter.cancelled():
                self.in_use += 1
                waiter.set_result(None)

    async def acquire(self):
        waiter = asyncio.get_running_loop().create_future()
        self.waiters.append(waiter)
        self._wake()
        try:
            await waiter
        except asyncio.CancelledError:
            # A grant can race cancellation before the coroutine resumes.
            if not waiter.cancelled():
                self.in_use -= 1
            self._wake()
            raise

    def release(self, overloaded):
        now = perf_counter()
        self.in_use -= 1
        if overloaded:
            # Coalesce simultaneous capacity responses into one cut per 50 ms.
            if now >= self.next_cut and self.limit > 1:
                self.limit = max(1, self.limit // 2)
                self.minimum = min(self.limit, self.minimum)
                self.cuts += 1
                self.next_cut = now + 0.05
            self.next_growth = now + 0.1
        elif now >= self.next_growth and self.limit < self.maximum:
            self.limit += 1
            self.increases += 1
            self.next_growth = now + 0.1
        self._wake()
