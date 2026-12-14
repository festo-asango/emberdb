"""Micro-benchmark: sequential writes, random reads, range scans.

python examples/benchmark.py --n 100000
"""

from __future__ import annotations

import argparse
import itertools
import random
import tempfile
import time

from emberdb import EmberDB, Options


def timed(label: str, n: int, fn) -> None:
    t0 = time.perf_counter()
    fn()
    dt = time.perf_counter() - t0
    print(f"{label:<28} {n:>9,} ops  {dt:7.2f}s  {n / dt:>10,.0f} ops/s")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100_000)
    ap.add_argument("--value-size", type=int, default=100)
    args = ap.parse_args()
    n = args.n
    value = b"x" * args.value_size
    keys = [f"key{i:09d}".encode() for i in range(n)]
    rng = random.Random(42)

    with tempfile.TemporaryDirectory() as d:
        db = EmberDB(d, Options(memtable_limit_bytes=2 * 1024 * 1024))

        def writes():
            for k in keys:
                db.put(k, value)

        def random_reads():
            for _ in range(n):
                db.get(keys[rng.randrange(n)])

        def missing_reads():
            for i in range(n):
                db.get(f"missing{i}".encode())

        def scans():
            for _ in range(1000):
                start = keys[rng.randrange(n)]
                for _ in itertools.islice(db.scan(start), 100):
                    pass

        timed("sequential put", n, writes)
        db.flush()
        timed("random get (hit)", n, random_reads)
        timed("random get (miss, bloom)", n, missing_reads)
        timed("scan 100 keys x 1000", 100_000, scans)
        info = db.info()
        print(
            f"\nsstables: {len(info['sstables'])}, flushes: {info['stats']['flushes']}, "
            f"compactions: {info['stats']['compactions']}, "
            f"bloom skips: {info['stats']['bloom_skips']:,}"
        )
        db.close()


if __name__ == "__main__":
    main()
