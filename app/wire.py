"""Wire format for delta repair blocks.

On the upload stream, after the server's repair plan, the client sends a
sequence of records::

    [0x01][block index, uint32 big-endian][block body]

The body length is implied by the block index (last block may be short), so
:class:`RepairParser` can frame records from an arbitrary byte stream without
an explicit length prefix.
"""

from __future__ import annotations

import struct

BLOCK_RECORD = 0x01
_INDEX = struct.Struct("!I")


def encode_block_record(index: int, body: bytes) -> bytes:
    return bytes([BLOCK_RECORD]) + _INDEX.pack(index) + body


class RepairParser:
    """Incremental parser for repair block records."""

    def __init__(self, size: int, block_size: int) -> None:
        self.size = size
        self.block_size = block_size
        self._buf = bytearray()
        self._cur: tuple[int, bytearray] | None = None
        self.body_bytes = 0

    def block_length(self, index: int) -> int:
        offset = index * self.block_size
        return max(0, min(self.block_size, self.size - offset))

    def feed(self, data: bytes) -> list[tuple[int, bytes]]:
        self._buf += data
        ready: list[tuple[int, bytes]] = []
        while True:
            if self._cur is None:
                if len(self._buf) < 5:
                    break
                if self._buf[0] != BLOCK_RECORD:
                    raise ValueError(f"unknown repair record type {self._buf[0]}")
                index = _INDEX.unpack(bytes(self._buf[1:5]))[0]
                del self._buf[:5]
                if index >= (self.size + self.block_size - 1) // self.block_size:
                    raise ValueError(f"repair block index {index} out of range")
                self._cur = (index, bytearray())
            index, body = self._cur
            want = self.block_length(index)
            take = min(want - len(body), len(self._buf))
            body += self._buf[:take]
            del self._buf[:take]
            self.body_bytes += take
            if len(body) < want:
                break
            ready.append((index, bytes(body)))
            self._cur = None
        return ready

    def finish(self) -> None:
        if self._buf or self._cur is not None:
            raise ValueError("truncated repair block stream")
