import asyncio
import unittest
from unittest.mock import patch

from feedback import FeedbackWindow


class FeedbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_overload_coalesces_and_recovers_one_at_a_time(self):
        with patch("feedback.perf_counter", return_value=0) as now:
            window = FeedbackWindow(4)
            for _ in range(4):
                await window.acquire()
            for _ in range(4):
                window.release(True)
            self.assertEqual((window.limit, window.cuts), (2, 1))
            for instant, expected in [(0.01, 2), (0.11, 3), (0.12, 3), (0.25, 4), (1, 4)]:
                now.return_value = instant
                await window.acquire()
                window.release(False)
                self.assertEqual(window.limit, expected)

    async def test_cancelled_waiter_does_not_lose_a_slot(self):
        window = FeedbackWindow(1)
        await window.acquire()
        first = asyncio.create_task(window.acquire())
        second = asyncio.create_task(window.acquire())
        await asyncio.sleep(0)
        window.release(False)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        await asyncio.wait_for(second, 1)
        self.assertEqual(window.in_use, 1)
        window.release(True)
        self.assertEqual(window.limit, 1)
        self.assertEqual(window.in_use, 0)
