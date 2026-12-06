"""Length-prefixed payload segments."""

from __future__ import annotations

import os
import struct
from pathlib import Path

from queueclient.checksum import payload_crc
from queueclient.constants import SEGMENT_HEADER_SIZE, SEGMENT_MAGIC, SEGMENT_VERSION
from queueclient.errors import CorruptData
from queueclient.pointer import Pointer


def header_bytes() -> bytes:
    return SEGMENT_MAGIC + struct.pack(">HH", SEGMENT_VERSION, 0)


class SegmentStore:
    """One directory of segment files per queue."""

    def __init__(self, root: Path, *, fsync: bool) -> None:
        self.root = root
        self.fsync = fsync

    def repair_all(self) -> None:
        if not self.root.exists():
            return
        for queue_dir in self.root.iterdir():
            if not queue_dir.is_dir():
                continue
            for path in queue_dir.glob("*.seg"):
                self._repair_file(path)

    def segment_size(self, queue: str, segment_id: int) -> int:
        path = self._path(queue, segment_id)
        if not path.exists():
            return 0
        return path.stat().st_size

    def append(self, queue: str, segment_id: int, payload: bytes) -> Pointer:
        path = self._path(queue, segment_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists() or path.stat().st_size == 0:
            with path.open("wb") as handle:
                handle.write(header_bytes())
                handle.flush()
                if self.fsync:
                    os.fsync(handle.fileno())
        position = path.stat().st_size
        crc = payload_crc(payload)
        record = struct.pack(">II", len(payload), crc) + payload
        with path.open("ab") as handle:
            handle.write(record)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())
        return Pointer(queue=queue, segment=segment_id, position=position, length=len(payload), crc=crc)

    def read(self, pointer: Pointer) -> bytes:
        path = self._path(pointer.queue, pointer.segment)
        if not path.exists():
            raise CorruptData("segment file is missing")
        with path.open("rb") as handle:
            handle.seek(pointer.position)
            header = handle.read(8)
            if len(header) != 8:
                raise CorruptData("segment record is truncated")
            length, crc = struct.unpack(">II", header)
            if length != pointer.length or crc != pointer.crc:
                raise CorruptData("segment record does not match its pointer")
            payload = handle.read(length)
        if len(payload) != length or payload_crc(payload) != crc:
            raise CorruptData("segment payload failed its checksum")
        return payload

    def list_segments(self, queue: str) -> list[int]:
        directory = self.root / queue
        if not directory.exists():
            return []
        found: list[int] = []
        for path in directory.glob("*.seg"):
            try:
                found.append(int(path.stem))
            except ValueError:
                continue
        return sorted(found)

    def list_queues(self) -> list[str]:
        if not self.root.exists():
            return []
        return sorted(path.name for path in self.root.iterdir() if path.is_dir())

    def delete_segment(self, queue: str, segment_id: int) -> None:
        path = self._path(queue, segment_id)
        if path.exists():
            path.unlink()

    def delete_queue(self, queue: str) -> None:
        directory = self.root / queue
        if not directory.exists():
            return
        for path in directory.glob("*.seg"):
            path.unlink()
        directory.rmdir()

    def _path(self, queue: str, segment_id: int) -> Path:
        if segment_id < 1:
            raise CorruptData("segment id is invalid")
        return self.root / queue / f"{segment_id:08d}.seg"

    def _repair_file(self, path: Path) -> None:
        data = path.read_bytes()
        if not data:
            return
        if len(data) < SEGMENT_HEADER_SIZE:
            if header_bytes().startswith(data):
                self._truncate(path, 0)
            else:
                raise CorruptData("segment header is invalid")
            return
        if data[:4] != SEGMENT_MAGIC:
            raise CorruptData("segment magic is invalid")
        version = struct.unpack(">H", data[4:6])[0]
        if version != SEGMENT_VERSION:
            raise CorruptData("segment version is not supported")
        position = SEGMENT_HEADER_SIZE
        valid = SEGMENT_HEADER_SIZE
        while position + 8 <= len(data):
            length, crc = struct.unpack(">II", data[position : position + 8])
            end = position + 8 + length
            if end > len(data):
                break
            payload = data[position + 8 : end]
            if payload_crc(payload) != crc:
                raise CorruptData("segment checksum mismatch")
            position = end
            valid = end
        if valid != len(data):
            self._truncate(path, valid)

    def _truncate(self, path: Path, size: int) -> None:
        with path.open("r+b") as handle:
            handle.truncate(size)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())
