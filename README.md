# 🔥 emberdb

**A persistent, crash-safe LSM-tree key/value store, written from scratch in pure Python.**

![CI](https://github.com/sharp-boy799/emberdb/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![Dependencies](https://img.shields.io/badge/dependencies-zero-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

emberdb uses the same architecture as LevelDB, RocksDB and Cassandra
(a Log-Structured Merge tree), stripped down to a codebase you can read in an afternoon.
It has no third-party dependencies.

```python
from emberdb import EmberDB

with EmberDB("./data") as db:
    db.put("user:1", '{"name": "Ada"}')
    db.put("user:2", '{"name": "Linus"}')
    db.delete("user:2")

    print(db.get("user:1"))           # b'{"name": "Ada"}'
    for key, value in db.scan(prefix="user:"):
        print(key, value)
```

## Features

- **Write-ahead log** with CRC32 checksums. Acknowledged writes survive a crash, and a torn
  write at the tail of the log is detected and dropped on recovery.
- **Skip-list memtable**: O(log n) expected inserts, kept in sorted order for cheap flushes.
- **Immutable SSTables** with a sparse index and a memory-mapped read path.
- **Bloom filters** (double hashing over BLAKE2b) so a lookup skips files that can't contain
  the key. Misses run about 5× faster than hits.
- **Compaction** that merges tables with a heap-based k-way merge, then drops shadowed versions
  and tombstones.
- **Atomic manifest**: the set of live tables changes with an `os.replace`, so the store is
  never half-updated on disk. Orphaned files from interrupted flushes are cleaned up on open.
- **Range scans** with `start`/`end`/`prefix`, merged across the memtable and all tables.
- **Thread-safe** public API, a **CLI** and an **interactive shell**.

## Architecture

```mermaid
flowchart LR
    W[put / delete] --> WAL[(Write-ahead log)]
    WAL --> MT[Memtable<br/>skip list]
    MT -- full --> F[Flush]
    F --> S1[(SSTable n)]
    S1 & S2[(SSTable n-1)] & S3[(SSTable ...)] -- compaction --> C[(Merged SSTable)]
    R[get / scan] --> MT
    R --> BF{Bloom filter}
    BF -- maybe --> S1
    BF -- no --> SKIP[skip file]
```

| Module | Responsibility |
|---|---|
| `wal.py` | Append-only log, checksummed records, crash recovery |
| `memtable.py` | Skip list with tombstones and memory accounting |
| `sstable.py` | On-disk format, sparse index, mmap reads |
| `bloom.py` | Bloom filter sized from capacity and target false-positive rate |
| `merge.py` | Newest-wins k-way merge used by scans and compaction |
| `db.py` | Public API, flush/compaction policy, manifest |

### SSTable format

```
| data entries | sparse index | bloom filter | footer (48 bytes) |
  klen vlen key value          every 16th key + offset          offsets, count, magic
```

## Benchmarks

`python examples/benchmark.py --n 100000` on a 2-core cloud VM, Python 3.13, 100-byte values:

| Operation | Throughput |
|---|---|
| Sequential `put` | ~143,000 ops/s |
| Random `get` (hit) | ~112,000 ops/s |
| Random `get` (miss, rejected by bloom filter) | ~612,000 ops/s |
| Range scan | ~1,480,000 keys/s |

## CLI

```bash
pip install -e .
emberdb ./data put greeting "hello world"
emberdb ./data get greeting
emberdb ./data scan --prefix user: --limit 20
emberdb ./data info
emberdb ./data            # interactive shell
```

## Testing

```bash
pip install -e ".[dev]"
pytest
```

Besides unit tests for every component, the suite includes a **randomized model check**:
thousands of random puts, deletes, reads and reopens are run against both emberdb and a plain
Python `dict`, and every read must match.

## Design notes and limits

- Compaction is *full*: when the table count reaches `compaction_trigger`, all tables are merged
  into one. This keeps reads fast and makes dropping tombstones safe. Leveled compaction (as in
  LevelDB) is on the roadmap for larger datasets.
- `sync_writes=True` calls `fsync` after every WAL append for full durability; the default
  trades that for throughput, as most embedded stores do.
- One process per data directory. There is no cross-process locking yet.

## Roadmap

- [ ] Leveled compaction
- [ ] Block compression (zlib/lz4)
- [ ] Snapshots and MVCC sequence numbers
- [ ] Background flush thread

## License

MIT
