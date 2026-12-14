"""Bloom filter used by SSTables to skip files that cannot contain a key.

Uses the Kirsch–Mitzenmacher double hashing trick: two 64-bit halves of a
single BLAKE2b digest generate all ``k`` probe positions.
"""

from __future__ import annotations

import hashlib
import math
import struct


class BloomFilter:
    __slots__ = ("num_bits", "num_hashes", "bits")

    def __init__(self, num_bits: int, num_hashes: int, bits: bytearray | None = None) -> None:
        self.num_bits = max(8, num_bits)
        self.num_hashes = max(1, num_hashes)
        self.bits = bits if bits is not None else bytearray((self.num_bits + 7) // 8)

    @classmethod
    def for_capacity(cls, n_items: int, fp_rate: float = 0.01) -> BloomFilter:
        n = max(1, n_items)
        m = math.ceil(-n * math.log(fp_rate) / (math.log(2) ** 2))
        k = max(1, round(m / n * math.log(2)))
        return cls(m, k)

    def _positions(self, key: bytes):
        digest = hashlib.blake2b(key, digest_size=16).digest()
        h1, h2 = struct.unpack("<QQ", digest)
        for i in range(self.num_hashes):
            yield (h1 + i * h2) % self.num_bits

    def add(self, key: bytes) -> None:
        for pos in self._positions(key):
            self.bits[pos >> 3] |= 1 << (pos & 7)

    def __contains__(self, key: bytes) -> bool:
        return all(self.bits[pos >> 3] & (1 << (pos & 7)) for pos in self._positions(key))

    # ------------------------------------------------------------ serialize
    def to_bytes(self) -> bytes:
        return struct.pack("<II", self.num_bits, self.num_hashes) + bytes(self.bits)

    @classmethod
    def from_bytes(cls, data: bytes) -> BloomFilter:
        num_bits, num_hashes = struct.unpack_from("<II", data, 0)
        return cls(num_bits, num_hashes, bytearray(data[8:]))
