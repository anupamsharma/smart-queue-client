"""Restricted configuration language."""

from __future__ import annotations

import unittest

from queueclient.dsl.loader import evaluate, loads
from queueclient.errors import ConfigError, DslError


class DslTests(unittest.TestCase):
    def test_time_and_size_helpers(self) -> None:
        self.assertEqual(evaluate("seconds(2)"), 2_000)
        self.assertEqual(evaluate("minutes(1)"), 60_000)
        self.assertEqual(evaluate("hours(1)"), 3_600_000)
        self.assertEqual(evaluate("days(1)"), 86_400_000)
        self.assertEqual(evaluate("kb(2)"), 2_048)
        self.assertEqual(evaluate("mb(1)"), 1_048_576)
        self.assertEqual(evaluate("hours(1) + minutes(30)"), 5_400_000)

    def test_script_builds_a_program(self) -> None:
        program = loads(
            """
queue("jobs.dlq", max_length=10)
queue(
    "jobs",
    dead_letter="jobs.dlq",
    max_deliveries=4,
    retry_delay_ms=seconds(2),
    message_ttl_ms=hours(1),
    max_bytes=mb(8),
)
group("workers", queue="jobs", visibility_timeout_ms=seconds(15), prefetch=4)
producer("app", queue="jobs", content_type="application/json", compression="zlib")
setting("snapshot_every", 3)
"""
        )
        jobs = next(item for item in program.queues if item.name == "jobs")
        self.assertEqual(jobs.retry_delay_ms, 2_000)
        self.assertEqual(jobs.message_ttl_ms, 3_600_000)
        self.assertEqual(jobs.max_bytes, 8 * 1_048_576)
        self.assertEqual(program.groups[0].visibility_timeout_ms, 15_000)
        self.assertEqual(program.producers[0].compression, "zlib")
        self.assertEqual(program.settings["snapshot_every"], 3)

    def test_dead_letter_cycle_is_rejected(self) -> None:
        with self.assertRaises(ConfigError):
            loads(
                """
queue("a", dead_letter="b")
queue("b", dead_letter="a")
"""
            )

    def test_duplicate_queue_is_rejected(self) -> None:
        with self.assertRaises(ConfigError):
            loads(
                """
queue("jobs")
queue("jobs")
"""
            )

    def test_escape_attempts_are_rejected(self) -> None:
        samples = [
            "import os",
            "queue.__class__",
            "(lambda: 1)()",
            "().__class__",
            "open('x')",
            "for n in (1, 2):\n    queue('jobs')",
            "def f():\n    return 1",
            "[n for n in (1, 2)]",
            "2 ** 30",
        ]
        for source in samples:
            with self.subTest(source=source):
                with self.assertRaises(DslError):
                    loads(source)

    def test_unknown_name_is_reported_without_a_path(self) -> None:
        with self.assertRaises(DslError) as caught:
            loads("missing()")
        self.assertNotIn("/", str(caught.exception))
        self.assertIn("missing", str(caught.exception))
