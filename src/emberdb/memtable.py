"""In-memory write buffer backed by a probabilistic skip list.

A skip list gives O(log n) expected insert / lookup while keeping keys in
sorted order, which makes flushing to an SSTable a simple linear walk.
Deletes are stored as tombstones (``value is None``) so they can shadow older
values that already live on disk.
"""

from __future__ import annotations

import random
from collections.abc import Iterator

MAX_LEVEL = 16
P = 0.5

_MISSING = object()


class _Node:
    __slots__ = ("key", "value", "forward")

    def __init__(self, key: bytes | None, value: bytes | None, level: int) -> None:
        self.key = key
        self.value = value
        self.forward: list[_Node | None] = [None] * level


class SkipList:
    def __init__(self, seed: int | None = None) -> None:
        self._head = _Node(None, None, MAX_LEVEL)
        self._level = 1
        self._len = 0
        self._rng = random.Random(seed)

    def __len__(self) -> int:
        return self._len

    def _random_level(self) -> int:
        lvl = 1
        while lvl < MAX_LEVEL and self._rng.random() < P:
            lvl += 1
        return lvl

    def _find_update(self, key: bytes) -> tuple[list[_Node], _Node | None]:
        update: list[_Node] = [self._head] * MAX_LEVEL
        node = self._head
        for i in range(self._level - 1, -1, -1):
            nxt = node.forward[i]
            while nxt is not None and nxt.key < key:  # type: ignore[operator]
                node = nxt
                nxt = node.forward[i]
            update[i] = node
        return update, node.forward[0]

    def put(self, key: bytes, value: bytes | None) -> bool:
        """Insert or overwrite. Returns True if the key was new."""
        update, candidate = self._find_update(key)
        if candidate is not None and candidate.key == key:
            candidate.value = value
            return False
        lvl = self._random_level()
        if lvl > self._level:
            for i in range(self._level, lvl):
                update[i] = self._head
            self._level = lvl
        node = _Node(key, value, lvl)
        for i in range(lvl):
            node.forward[i] = update[i].forward[i]
            update[i].forward[i] = node
        self._len += 1
        return True

    def get(self, key: bytes, default: object = _MISSING) -> object:
        node = self._head
        for i in range(self._level - 1, -1, -1):
            nxt = node.forward[i]
            while nxt is not None and nxt.key < key:  # type: ignore[operator]
                node = nxt
                nxt = node.forward[i]
        node = node.forward[0]  # type: ignore[assignment]
        if node is not None and node.key == key:
            return node.value
        return default

    def items(self, start: bytes | None = None) -> Iterator[tuple[bytes, bytes | None]]:
        if start is None:
            node = self._head.forward[0]
        else:
            _, node = self._find_update(start)
        while node is not None:
            yield node.key, node.value  # type: ignore[misc]
            node = node.forward[0]


class MemTable:
    """Skip list plus approximate memory accounting."""

    MISSING = _MISSING

    def __init__(self) -> None:
        self._data = SkipList()
        self.approx_bytes = 0

    def __len__(self) -> int:
        return len(self._data)

    def put(self, key: bytes, value: bytes | None) -> None:
        self._data.put(key, value)
        self.approx_bytes += len(key) + (len(value) if value else 0) + 32

    def get(self, key: bytes) -> object:
        """Return the value, ``None`` for a tombstone, or ``MemTable.MISSING``."""
        return self._data.get(key)

    def items(self, start: bytes | None = None) -> Iterator[tuple[bytes, bytes | None]]:
        return self._data.items(start)
