"""Sorted String Tables: immutable, sorted, on-disk key/value files.

File layout::

    +------------------+  offset 0
    | data entries     |  klen:u32 vlen:u32 key value   (vlen=0xFFFFFFFF -> tombstone)
    +------------------+  index_off
    | sparse index     |  count:u32 { klen:u32 key offset:u64 }*  maxklen:u32 maxkey
    +------------------+  bloom_off
    | bloom filter     |
    +------------------+
    | footer (48 B)    |  index_off index_len bloom_off bloom_len count magic  (u64 each)
    +------------------+

Only every ``INDEX_INTERVAL``-th key is indexed, so the index stays small and a
point lookup costs one binary search plus a short linear scan.
"""

from __future__ import annotations

import bisect
import mmap
import os
import struct
from collections.abc import Iterable, Iterator
from pathlib import Path

from .bloom import BloomFilter

MAGIC = 0x454D424552444231  # "EMBERDB1"
INDEX_INTERVAL = 16
TOMBSTONE_LEN = 0xFFFFFFFF

_ENTRY = struct.Struct("<II")
_FOOTER = struct.Struct("<QQQQQQ")

_MISSING = object()


class SSTableError(Exception):
    pass


def write_sstable(
    path: str | os.PathLike[str],
    items: Iterable[tuple[bytes, bytes | None]],
    *,
    expected_items: int = 1024,
    fp_rate: float = 0.01,
) -> int:
    """Write sorted ``items`` to ``path`` atomically. Returns the entry count."""
    path = Path(path)
    tmp = path.with_suffix(path.suffix + ".tmp")
    bloom = BloomFilter.for_capacity(expected_items, fp_rate)
    index: list[tuple[bytes, int]] = []
    count = 0
    prev: bytes | None = None
    max_key = b""

    with open(tmp, "wb") as fh:
        offset = 0
        for key, value in items:
            if prev is not None and key <= prev:
                raise SSTableError("keys must be strictly increasing")
            prev = key
            if count % INDEX_INTERVAL == 0:
                index.append((key, offset))
            vlen = TOMBSTONE_LEN if value is None else len(value)
            record = _ENTRY.pack(len(key), vlen) + key + (value or b"")
            fh.write(record)
            offset += len(record)
            bloom.add(key)
            max_key = key
            count += 1

        index_off = offset
        parts = [struct.pack("<I", len(index))]
        for key, off in index:
            parts.append(struct.pack("<I", len(key)) + key + struct.pack("<Q", off))
        parts.append(struct.pack("<I", len(max_key)) + max_key)
        index_blob = b"".join(parts)
        fh.write(index_blob)

        bloom_off = index_off + len(index_blob)
        bloom_blob = bloom.to_bytes()
        fh.write(bloom_blob)

        fh.write(_FOOTER.pack(index_off, len(index_blob), bloom_off, len(bloom_blob), count, MAGIC))
        fh.flush()
        os.fsync(fh.fileno())

    os.replace(tmp, path)
    return count


class SSTable:
    """Read-only, memory-mapped view of an SSTable file."""

    MISSING = _MISSING

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)
        self._fh = open(self.path, "rb")
        size = os.fstat(self._fh.fileno()).st_size
        if size < _FOOTER.size:
            raise SSTableError(f"{self.path} is too small to be an SSTable")
        self._mm = mmap.mmap(self._fh.fileno(), 0, access=mmap.ACCESS_READ)
        (self._index_off, index_len, bloom_off, bloom_len, self.count, magic) = _FOOTER.unpack_from(
            self._mm, size - _FOOTER.size
        )
        if magic != MAGIC:
            raise SSTableError(f"{self.path}: bad magic number")
        self._index_keys, self._index_offsets, self.max_key = self._parse_index(
            self._mm[self._index_off : self._index_off + index_len]
        )
        self.min_key = self._index_keys[0] if self._index_keys else b""
        self.bloom = BloomFilter.from_bytes(self._mm[bloom_off : bloom_off + bloom_len])
        self.size_bytes = size

    @staticmethod
    def _parse_index(blob: bytes) -> tuple[list[bytes], list[int], bytes]:
        (n,) = struct.unpack_from("<I", blob, 0)
        pos = 4
        keys, offsets = [], []
        for _ in range(n):
            (klen,) = struct.unpack_from("<I", blob, pos)
            pos += 4
            keys.append(bytes(blob[pos : pos + klen]))
            pos += klen
            (off,) = struct.unpack_from("<Q", blob, pos)
            pos += 8
            offsets.append(off)
        (mlen,) = struct.unpack_from("<I", blob, pos)
        max_key = bytes(blob[pos + 4 : pos + 4 + mlen])
        return keys, offsets, max_key

    # ----------------------------------------------------------------- reads
    def _scan_from(self, offset: int) -> Iterator[tuple[bytes, bytes | None]]:
        mm, end = self._mm, self._index_off
        while offset < end:
            klen, vlen = _ENTRY.unpack_from(mm, offset)
            offset += _ENTRY.size
            key = mm[offset : offset + klen]
            offset += klen
            if vlen == TOMBSTONE_LEN:
                yield key, None
            else:
                yield key, mm[offset : offset + vlen]
                offset += vlen

    def get(self, key: bytes) -> object:
        """Return value, ``None`` for a tombstone, or ``SSTable.MISSING``."""
        if key not in self.bloom or not self._index_keys:
            return _MISSING
        if key < self.min_key or key > self.max_key:
            return _MISSING
        i = bisect.bisect_right(self._index_keys, key) - 1
        for k, v in self._scan_from(self._index_offsets[i]):
            if k == key:
                return v
            if k > key:
                break
        return _MISSING

    def items(self, start: bytes | None = None) -> Iterator[tuple[bytes, bytes | None]]:
        if not self._index_keys:
            return
        if start is None or start <= self.min_key:
            offset = 0
        else:
            i = max(0, bisect.bisect_right(self._index_keys, start) - 1)
            offset = self._index_offsets[i]
        for k, v in self._scan_from(offset):
            if start is not None and k < start:
                continue
            yield k, v

    def close(self) -> None:
        self._mm.close()
        self._fh.close()

    def __repr__(self) -> str:
        return f"SSTable({self.path.name!r}, count={self.count})"
