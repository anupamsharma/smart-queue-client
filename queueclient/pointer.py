"""Location of a payload inside a segment file."""

from __future__ import annotations

from dataclasses import dataclass

from queueclient.errors import CorruptData


@dataclass(frozen=True)
class Pointer:
    """Byte range of one payload inside a queue segment."""

    queue: str
    segment: int
    position: int
    length: int
    crc: int

    def to_dict(self) -> dict[str, object]:
        return {
            "queue": self.queue,
            "segment": self.segment,
            "position": self.position,
            "length": self.length,
            "crc": self.crc,
        }

    @classmethod
    def from_dict(cls, data: object) -> Pointer:
        if not isinstance(data, dict):
            raise CorruptData("pointer must be an object")
        try:
            pointer = cls(
                queue=data["queue"],
                segment=data["segment"],
                position=data["position"],
                length=data["length"],
                crc=data["crc"],
            )
        except (KeyError, TypeError) as exc:
            raise CorruptData("pointer is missing fields") from None
        pointer._check()
        return pointer

    def _check(self) -> None:
        if not isinstance(self.queue, str) or not self.queue:
            raise CorruptData("pointer queue is invalid")
        for field in (self.segment, self.position, self.length, self.crc):
            if isinstance(field, bool) or not isinstance(field, int) or field < 0:
                raise CorruptData("pointer field is invalid")
        if self.segment < 1 or self.position < 8:
            raise CorruptData("pointer coordinates are invalid")
