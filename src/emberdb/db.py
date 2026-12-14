"""The public ``EmberDB`` API that ties WAL, memtable and SSTables together.

Write path::

    put/delete -> WAL append -> memtable insert -> (memtable full?) -> flush to SSTable

Read path::

    memtable -> newest SSTable -> ... -> oldest SSTable   (first hit wins)

The set of live SSTables is recorded in a JSON ``MANIFEST`` that is replaced
atomically (write temp file + ``os.replace``), so the on-disk state is always
either the old or the new table set, never a mix.
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

from .memtable import MemTable
from .merge import merge_sorted
from .sstable import SSTable, write_sstable
from .wal import WriteAheadLog

Key = str | bytes
Value = str | bytes


def _b(x: Key) -> bytes:
    if isinstance(x, bytes):
        return x
    if isinstance(x, str):
        return x.encode("utf-8")
    raise TypeError(f"keys and values must be str or bytes, got {type(x).__name__}")


@dataclass
class Options:
    memtable_limit_bytes: int = 4 * 1024 * 1024
    compaction_trigger: int = 4
    sync_writes: bool = False
    bloom_fp_rate: float = 0.01


@dataclass
class Stats:
    puts: int = 0
    deletes: int = 0
    gets: int = 0
    flushes: int = 0
    compactions: int = 0
    bloom_skips: int = 0
    last_flush_ms: float = 0.0
    last_compaction_ms: float = 0.0
    extra: dict = field(default_factory=dict)


class EmberDB:
    """A persistent, embedded key/value store built on an LSM tree.

    >>> import tempfile
    >>> with EmberDB(tempfile.mkdtemp()) as db:
    ...     db.put("hello", "world")
    ...     db.get("hello")
    b'world'
    """

    MANIFEST = "MANIFEST"
    WAL_NAME = "wal.log"

    def __init__(self, path: str | os.PathLike[str], options: Options | None = None) -> None:
        self.path = Path(path)
        self.path.mkdir(parents=True, exist_ok=True)
        self.options = options or Options()
        self.stats = Stats()
        self._lock = threading.RLock()
        self._closed = False

        manifest = self._load_manifest()
        self._next_id: int = manifest["next_id"]
        # newest first
        self._tables: list[SSTable] = [SSTable(self._sst_path(i)) for i in manifest["tables"]]
        self._table_ids: list[int] = list(manifest["tables"])
        self._remove_orphans()

        self._memtable = MemTable()
        wal_path = self.path / self.WAL_NAME
        for key, value in WriteAheadLog.replay(wal_path):
            self._memtable.put(key, value)
        self._wal = WriteAheadLog(wal_path, sync=self.options.sync_writes)

    # ---------------------------------------------------------------- helpers
    def _sst_path(self, table_id: int) -> Path:
        return self.path / f"{table_id:08d}.sst"

    def _load_manifest(self) -> dict:
        p = self.path / self.MANIFEST
        if not p.exists():
            return {"next_id": 1, "tables": []}
        return json.loads(p.read_text())

    def _save_manifest(self) -> None:
        tmp = self.path / (self.MANIFEST + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"next_id": self._next_id, "tables": self._table_ids}, fh)
            fh.flush()
            # fsync through the writable handle: Windows rejects fsync on read-only handles
            os.fsync(fh.fileno())
        os.replace(tmp, self.path / self.MANIFEST)

    def _remove_orphans(self) -> None:
        """Delete SSTables left behind by a crash mid-flush or mid-compaction."""
        live = {self._sst_path(i).name for i in self._table_ids}
        for f in self.path.iterdir():
            if (f.suffix == ".sst" and f.name not in live) or f.name.endswith(".tmp"):
                f.unlink(missing_ok=True)

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("database is closed")

    # ----------------------------------------------------------------- writes
    def put(self, key: Key, value: Value) -> None:
        k, v = _b(key), _b(value)
        with self._lock:
            self._check_open()
            self._wal.append(k, v)
            self._memtable.put(k, v)
            self.stats.puts += 1
            self._maybe_flush()

    def delete(self, key: Key) -> None:
        k = _b(key)
        with self._lock:
            self._check_open()
            self._wal.append(k, None)
            self._memtable.put(k, None)
            self.stats.deletes += 1
            self._maybe_flush()

    def write_batch(self, ops: list[tuple[Key, Value | None]]) -> None:
        """Apply several puts (value) / deletes (None) under one lock."""
        with self._lock:
            for key, value in ops:
                if value is None:
                    self.delete(key)
                else:
                    self.put(key, value)

    # ------------------------------------------------------------------ reads
    def get(self, key: Key, default: bytes | None = None) -> bytes | None:
        k = _b(key)
        with self._lock:
            self._check_open()
            self.stats.gets += 1
            hit = self._memtable.get(k)
            if hit is not MemTable.MISSING:
                return default if hit is None else hit  # type: ignore[return-value]
            for table in self._tables:
                if k not in table.bloom:
                    self.stats.bloom_skips += 1
                    continue
                hit = table.get(k)
                if hit is not SSTable.MISSING:
                    return default if hit is None else bytes(hit)  # type: ignore[arg-type]
            return default

    def __contains__(self, key: Key) -> bool:
        return self.get(key) is not None

    def scan(
        self, start: Key | None = None, end: Key | None = None, *, prefix: Key | None = None
    ) -> Iterator[tuple[bytes, bytes]]:
        """Iterate live pairs with ``start <= key < end`` in key order."""
        s = _b(start) if start is not None else None
        e = _b(end) if end is not None else None
        p = _b(prefix) if prefix is not None else None
        if p is not None and (s is None or s < p):
            s = p
        with self._lock:
            self._check_open()
            mem_snapshot = list(self._memtable.items(s))
            sources = [mem_snapshot] + [t.items(s) for t in self._tables]
            for k, v in merge_sorted(sources, drop_tombstones=True):
                if e is not None and k >= e:
                    break
                if p is not None and not k.startswith(p):
                    break
                yield k, v  # type: ignore[misc]

    # -------------------------------------------------------- flush/compact
    def _maybe_flush(self) -> None:
        if self._memtable.approx_bytes >= self.options.memtable_limit_bytes:
            self.flush()

    def flush(self) -> None:
        """Persist the memtable as a new SSTable and start a fresh WAL."""
        with self._lock:
            if len(self._memtable) == 0:
                return
            t0 = time.perf_counter()
            table_id = self._next_id
            self._next_id += 1
            path = self._sst_path(table_id)
            write_sstable(
                path,
                self._memtable.items(),
                expected_items=len(self._memtable),
                fp_rate=self.options.bloom_fp_rate,
            )
            self._tables.insert(0, SSTable(path))
            self._table_ids.insert(0, table_id)
            self._save_manifest()

            self._wal.delete()
            self._wal = WriteAheadLog(self.path / self.WAL_NAME, sync=self.options.sync_writes)
            self._memtable = MemTable()
            self.stats.flushes += 1
            self.stats.last_flush_ms = (time.perf_counter() - t0) * 1000

            if len(self._tables) >= self.options.compaction_trigger:
                self.compact()

    def compact(self) -> None:
        """Merge every SSTable into one, discarding shadowed values and tombstones."""
        with self._lock:
            if len(self._tables) <= 1:
                return
            t0 = time.perf_counter()
            table_id = self._next_id
            self._next_id += 1
            path = self._sst_path(table_id)
            expected = sum(t.count for t in self._tables)
            merged = merge_sorted([t.items() for t in self._tables], drop_tombstones=True)
            n = write_sstable(
                path, merged, expected_items=expected, fp_rate=self.options.bloom_fp_rate
            )

            old_tables, old_ids = self._tables, self._table_ids
            if n == 0:  # everything was deleted
                path.unlink(missing_ok=True)
                self._tables, self._table_ids = [], []
            else:
                self._tables, self._table_ids = [SSTable(path)], [table_id]
            self._save_manifest()
            for t in old_tables:
                t.close()
            for i in old_ids:
                self._sst_path(i).unlink(missing_ok=True)
            self.stats.compactions += 1
            self.stats.last_compaction_ms = (time.perf_counter() - t0) * 1000

    # -------------------------------------------------------------- lifecycle
    def info(self) -> dict:
        with self._lock:
            return {
                "path": str(self.path),
                "memtable_entries": len(self._memtable),
                "memtable_bytes": self._memtable.approx_bytes,
                "sstables": [
                    {"file": t.path.name, "entries": t.count, "bytes": t.size_bytes}
                    for t in self._tables
                ],
                "stats": {k: v for k, v in vars(self.stats).items() if k != "extra"},
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._wal.close()
            for t in self._tables:
                t.close()
            self._closed = True

    def __enter__(self) -> EmberDB:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
