import asyncio
import unittest
from unittest.mock import patch

from incident import fail_once, impaired
from latency_feedback import LatencyWindow


class LatencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_latency_before_503_and_recovery(self):
        with patch("latency_feedback.perf_counter", return_value=0) as clock, \
             patch("feedback.perf_counter", clock):
            window = LatencyWindow(6)
            for instant in (0.01, 0.03, 0.06):
                clock.return_value = instant
                await window.acquire()
                window.observe(False, 0.004)
            self.assertEqual((window.limit, window.latency_cuts, window.cuts), (5, 1, 0))
            clock.return_value = 0.20
            await window.acquire()
            window.observe(False, 0.001)
            self.assertEqual((window.limit, window.in_use), (6, 0))

    async def test_busy_pause_is_capped_and_local_to_one_sender(self):
        with patch("latency_feedback.perf_counter", return_value=0) as clock, \
             patch("feedback.perf_counter", clock):
            a, b = LatencyWindow(6), LatencyWindow(6)
            await a.acquire()
            a.observe(True, 0.100)
            self.assertEqual((a.limit, a.not_before), (3, 0.015))
            self.assertEqual((b.limit, b.not_before), (6, 0))
            waiting = asyncio.create_task(a.acquire())
            await asyncio.sleep(0)
            self.assertFalse(waiting.done())
            waiting.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiting
            self.assertEqual(a.in_use, 0)

    def test_same_fault_counts_in_each_window(self):
        for i in (2000, 8000):
            self.assertFalse(impaired(i-1) or impaired(i+192))
            self.assertEqual(sum(map(impaired, range(i, i+192))), 192)
            self.assertEqual(sum(map(fail_once, range(i, i+192))), 64)
