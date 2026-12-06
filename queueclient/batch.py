"""One atomic journal record: a sequence number plus a list of events."""

from __future__ import annotations

import json
from dataclasses import dataclass

from queueclient.checksum import crc_of_obj
from queueclient.errors import CorruptData


@dataclass
class EventBatch:
    """Events that must be applied together or not at all."""

    seq: int
    events: list[dict]

    def line(self) -> str:
        payload = {"events": self.events, "seq": self.seq}
        full = {"crc": crc_of_obj(payload), "events": self.events, "seq": self.seq}
        return json.dumps(full, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    @classmethod
    def parse(cls, line: str) -> EventBatch:
        try:
            data = json.loads(line)
        except json.JSONDecodeError:
            raise CorruptData("journal line is not valid json") from None
        if not isinstance(data, dict):
            raise CorruptData("journal line must be an object")
        if set(data) != {"crc", "events", "seq"}:
            raise CorruptData("journal line fields are invalid")
        crc = data["crc"]
        events = data["events"]
        seq = data["seq"]
        if isinstance(crc, bool) or not isinstance(crc, int):
            raise CorruptData("journal checksum is invalid")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
            raise CorruptData("journal sequence is invalid")
        if not isinstance(events, list) or not events:
            raise CorruptData("journal batch is empty")
        payload = {"events": events, "seq": seq}
        if crc_of_obj(payload) != (crc & 0xFFFFFFFF):
            raise CorruptData("journal checksum mismatch")
        return cls(seq=seq, events=events)
