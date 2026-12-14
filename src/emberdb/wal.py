"""Write-ahead log.

Every mutation is appended to the WAL *before* it is applied to the memtable,
so that a crash between the two never loses an acknowledged write.

Record layout (little-endian)::

    +--------+---------+---------+-------+-----+-------+
    | crc32  | key_len | val_len | flags | key | value |
    |  u32   |   u32   |   u32   |  u8   |     |       |
    +--------+---------+---------+-------+-----+-------+

The CRC covers everything after itself. On replay, a record whose CRC does not
match (or that is cut short) marks the end of the valid log: it is the tail of
a write that was in progress when the process died, and it is discarded.
"""

from __future__ import annotations

import os
import struct
import zlib
from collections.abc import Iterator
from pathlib import Path

_HEADER = struct.Struct("<IIIB")
FLAG_TOMBSTONE = 0x01


class WriteAheadLog:
    def __init__(self, path: str | os.PathLike[str], *, sync: bool = False) -> None:
        self.path = Path(path)
        self.sync = sync
        self._fh = open(self.path, "ab")

    # ------------------------------------------------------------------ write
    def append(self, key: bytes, value: bytes | None) -> None:
        flags = FLAG_TOMBSTONE if value is None else 0
        value = value or b""
        body = _HEADER.pack(0, len(key), len(value), flags)[4:] + key + value
        crc = zlib.crc32(body) & 0xFFFFFFFF
        self._fh.write(struct.pack("<I", crc) + body)
        self._fh.flush()
        if self.sync:
            os.fsync(self._fh.fileno())

    # ----------------------------------------------------------------- replay
    @staticmethod
    def replay(path: str | os.PathLike[str]) -> Iterator[tuple[bytes, bytes | None]]:
        """Yield ``(key, value)`` pairs; ``value`` is ``None`` for deletes."""
        path = Path(path)
        if not path.exists():
            return
        data = path.read_bytes()
        pos, n = 0, len(data)
        while pos + _HEADER.size <= n:
            crc, klen, vlen, flags = _HEADER.unpack_from(data, pos)
            end = pos + _HEADER.size + klen + vlen
            if end > n:
                break  # torn write at the tail
            body = data[pos + 4 : end]
            if zlib.crc32(body) & 0xFFFFFFFF != crc:
                break  # corrupted tail
            kstart = pos + _HEADER.size
            key = data[kstart : kstart + klen]
            value = None if flags & FLAG_TOMBSTONE else data[kstart + klen : end]
            yield key, value
            pos = end

    # -------------------------------------------------------------- lifecycle
    def close(self) -> None:
        if not self._fh.closed:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()

    def delete(self) -> None:
        self.close()
        self.path.unlink(missing_ok=True)
