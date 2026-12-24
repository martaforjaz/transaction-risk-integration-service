"""Window driven by recent HTTP latency plus the existing 503 control signal."""
import asyncio
from time import perf_counter

from feedback import FeedbackWindow


class LatencyWindow(FeedbackWindow):
    """One independent instance per sender, using only its own HTTP observations."""

    def __init__(self, maximum):
        super().__init__(maximum)
        self.samples = []
        self.latency_cuts = 0
        self.next_update = perf_counter() + 0.05
        self.not_before = 0

    async def acquire(self):
        # Share congestion across this sender's lanes only. Give other clients
        # a chance instead of immediately replacing a rejected request.
        while (delay := self.not_before - perf_counter()) > 0:
            await asyncio.sleep(delay)
        await super().acquire()

    def observe(self, overloaded, seconds):
        now = perf_counter()
        if overloaded:
            self.not_before = max(self.not_before, now + min(0.015, 1.5 * seconds))
        else:
            self.samples.append(seconds)
        if now >= self.next_update and self.samples:
            # Keep a transient spike from forcing the sender to back off for a long time.
            ordered = sorted(self.samples)
            median = ordered[len(ordered) // 2]
            self.samples.clear()
            self.next_update = now + 0.05
            if median > 0.002 and self.limit > 1 and now >= self.next_cut:
                self.limit -= 1
                self.minimum = min(self.minimum, self.limit)
                self.latency_cuts += 1
                self.next_cut = now + 0.05
                self.next_growth = now + 0.1
        self.release(overloaded)
