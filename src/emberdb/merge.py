"""K-way merge of sorted key/value streams with newest-wins semantics."""

from __future__ import annotations

import heapq
from collections.abc import Iterable, Iterator


def merge_sorted(
    sources: Iterable[Iterable[tuple[bytes, bytes | None]]],
    *,
    drop_tombstones: bool = False,
) -> Iterator[tuple[bytes, bytes | None]]:
    """Merge sorted streams. ``sources`` must be ordered newest first.

    When several streams contain the same key, the value from the newest stream
    wins and the others are discarded. Tombstones (``None`` values) are passed
    through unless ``drop_tombstones`` is set, which is only safe when the
    merge covers *every* older source of data.
    """
    iters = [iter(s) for s in sources]
    heap: list[tuple[bytes, int, bytes | None]] = []
    for rank, it in enumerate(iters):
        for key, value in it:
            heap.append((bytes(key), rank, value))
            break
    heapq.heapify(heap)

    last_key: bytes | None = None
    while heap:
        key, rank, value = heapq.heappop(heap)
        nxt = next(iters[rank], None)
        if nxt is not None:
            heapq.heappush(heap, (bytes(nxt[0]), rank, nxt[1]))
        if key == last_key:
            continue  # an older version of a key we already emitted
        last_key = key
        if value is None and drop_tombstones:
            continue
        yield key, (None if value is None else bytes(value))
