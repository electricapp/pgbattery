#!/usr/bin/env -S uv run --project testing python
"""A span follows the constants it names, and refuses what it cannot place."""

from __future__ import annotations

import dataclasses
import unittest

import fault_primitives as fp
from fault_timing import Span, SpanError, Timer

TIMINGS = fp.read_system_timings()


class SpanTests(unittest.TestCase):
    def test_a_span_is_its_timers(self) -> None:
        self.assertEqual(Span.parse("2 x lease").ms(TIMINGS), 2 * TIMINGS.lease_duration_ms)
        self.assertEqual(
            Span.parse("1 x election_max + 0.5 x lease").ms(TIMINGS),
            TIMINGS.latest_campaign_ms + TIMINGS.lease_duration_ms // 2,
        )

    def test_a_retuned_constant_moves_every_span_on_it(self) -> None:
        slower = dataclasses.replace(TIMINGS, lease_duration_ms=5_000)
        self.assertEqual(Span.parse("2 x lease").ms(slower), 10_000)

    def test_what_names_no_timer_is_refused(self) -> None:
        for text in ("", "5", "5s", "lease", "2 lease", "2 x leas", "2 x lease - 1 x lease"):
            with self.subTest(text=text), self.assertRaises(SpanError):
                Span.parse(text)

    def test_every_timer_resolves(self) -> None:
        for timer in Timer:
            with self.subTest(timer=timer):
                self.assertGreater(Span.parse(f"1 x {timer}").ms(TIMINGS), 0)


if __name__ == "__main__":
    unittest.main()
