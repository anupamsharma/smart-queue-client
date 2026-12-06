"""Checksum, backoff, and name checks."""

from __future__ import annotations

import unittest
import zlib

from queueclient.backoff import retry_delay_ms
from queueclient.checksum import crc_of_obj, payload_crc
from queueclient.errors import ValidationError
from queueclient.names import validate_name
from queueclient.serialize import encode_payload
from queueclient.specs import QueueSpec


class SupportTests(unittest.TestCase):
    def test_payload_crc_matches_zlib(self) -> None:
        payload = b"queue-client"
        self.assertEqual(payload_crc(payload), zlib.crc32(payload) & 0xFFFFFFFF)

    def test_object_crc_is_stable(self) -> None:
        left = crc_of_obj({"seq": 1, "events": [{"op": "purge", "queue": "jobs"}]})
        right = crc_of_obj({"events": [{"queue": "jobs", "op": "purge"}], "seq": 1})
        self.assertEqual(left, right)

    def test_retry_delay_caps(self) -> None:
        spec = QueueSpec("jobs", retry_delay_ms=100, retry_multiplier=2, retry_max_delay_ms=1_000)
        self.assertEqual([retry_delay_ms(attempt, spec) for attempt in range(1, 7)], [100, 200, 400, 800, 1000, 1000])

    def test_names_reject_paths_and_spaces(self) -> None:
        for value in ("", "has space", "../jobs", "jobs/a", ".hidden"):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    validate_name("queue", value)
        self.assertEqual(validate_name("queue", "jobs.dlq"), "jobs.dlq")

    def test_json_encoding_sorts_keys(self) -> None:
        stored, content_type, encoding, size = encode_payload({"b": 1, "a": True})
        self.assertEqual(content_type, "application/json")
        self.assertEqual(encoding, "")
        self.assertEqual(stored, b'{"a":true,"b":1}')
        self.assertEqual(size, len(stored))
