"""Topic pattern and header matching."""

from __future__ import annotations

import unittest

from queueclient.errors import ValidationError
from queueclient.routing import headers_match, topic_match, validate_topic_pattern
from queueclient.specs import BindingSpec


class TopicMatchTests(unittest.TestCase):
    def test_exact_and_wildcards(self) -> None:
        cases = {
            ("a.b", "a.b"): True,
            ("a.*", "a.b"): True,
            ("a.*", "a.b.c"): False,
            ("a.#", "a"): True,
            ("a.#", "a.b.c"): True,
            ("#", "a.b"): True,
            ("#", ""): True,
            ("*", "a"): True,
            ("*", "a.b"): False,
            ("*", ""): False,
            ("a.*.c", "a.b.c"): True,
            ("#.c", "a.b.c"): True,
            ("a.#.c", "a.c"): True,
            ("a.#.c", "a.b.c"): True,
            ("a.#.c", "a.b.d"): False,
            ("", ""): True,
            ("", "a"): False,
            ("a.b", "a"): False,
        }
        for (pattern, key), expected in cases.items():
            with self.subTest(pattern=pattern, key=key):
                self.assertEqual(topic_match(pattern, key), expected)

    def test_invalid_patterns_are_rejected(self) -> None:
        for pattern in ("a*", "a..b", "a.#b", "#a"):
            with self.subTest(pattern=pattern):
                with self.assertRaises(ValidationError):
                    validate_topic_pattern(pattern)

    def test_header_match_all_and_any(self) -> None:
        all_binding = BindingSpec("headers", "jobs", arguments=(("format", "json"), ("tier", "hot")))
        any_binding = BindingSpec(
            "headers", "jobs", match="any", arguments=(("format", "json"), ("tier", "hot"))
        )
        present = BindingSpec("headers", "jobs", arguments=(("trace", ""),))
        headers = {"format": "json", "tier": "cold", "trace": "1"}
        self.assertFalse(headers_match(all_binding, headers))
        self.assertTrue(headers_match(any_binding, headers))
        self.assertTrue(headers_match(present, headers))
        self.assertFalse(headers_match(present, {"format": "json"}))
        self.assertTrue(headers_match(BindingSpec("headers", "jobs"), {"a": "b"}))
