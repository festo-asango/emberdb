import random

import pytest

from emberdb.bloom import BloomFilter
from emberdb.memtable import MemTable, SkipList
from emberdb.merge import merge_sorted
from emberdb.sstable import SSTable, SSTableError, write_sstable
from emberdb.wal import WriteAheadLog


def test_skiplist_keeps_order_and_overwrites():
    sl = SkipList(seed=7)
    keys = [f"k{i:04d}".encode() for i in range(500)]
    shuffled = keys[:]
    random.Random(1).shuffle(shuffled)
    for k in shuffled:
        assert sl.put(k, k + b"!")
    assert not sl.put(keys[10], b"new")
    assert len(sl) == 500
    assert [k for k, _ in sl.items()] == keys
    assert sl.get(keys[10]) == b"new"
    assert [k for k, _ in sl.items(start=b"k0490")] == keys[490:]


def test_memtable_tombstone_vs_missing():
    mt = MemTable()
    mt.put(b"a", None)
    assert mt.get(b"a") is None
    assert mt.get(b"b") is MemTable.MISSING


def test_bloom_no_false_negatives_and_low_fp_rate():
    bf = BloomFilter.for_capacity(5000, 0.01)
    for i in range(5000):
        bf.add(f"in-{i}".encode())
    assert all(f"in-{i}".encode() in bf for i in range(5000))
    fp = sum(f"out-{i}".encode() in bf for i in range(20000)) / 20000
    assert fp < 0.03
    restored = BloomFilter.from_bytes(bf.to_bytes())
    assert b"in-42" in restored


def test_wal_replay_and_torn_tail(tmp_path):
    p = tmp_path / "wal.log"
    wal = WriteAheadLog(p)
    wal.append(b"a", b"1")
    wal.append(b"b", None)
    wal.close()
    with open(p, "ab") as fh:  # simulate a crash in the middle of a write
        fh.write(b"\x01\x02\x03garbage")
    assert list(WriteAheadLog.replay(p)) == [(b"a", b"1"), (b"b", None)]


def test_sstable_roundtrip(tmp_path):
    items = [(f"key{i:05d}".encode(), f"val{i}".encode()) for i in range(1000)]
    items[500] = (items[500][0], None)
    path = tmp_path / "t.sst"
    assert write_sstable(path, items, expected_items=len(items)) == 1000
    t = SSTable(path)
    assert t.get(b"key00000") == b"val0"
    assert t.get(b"key00999") == b"val999"
    assert t.get(b"key00500") is None  # tombstone
    assert t.get(b"nope") is SSTable.MISSING
    assert [k for k, _ in t.items(start=b"key00995")] == [items[i][0] for i in range(995, 1000)]
    assert t.min_key == b"key00000" and t.max_key == b"key00999"
    t.close()


def test_sstable_rejects_unsorted(tmp_path):
    with pytest.raises(SSTableError):
        write_sstable(tmp_path / "bad.sst", [(b"b", b"1"), (b"a", b"2")])


def test_merge_newest_wins():
    newer = [(b"a", b"new"), (b"c", None)]
    older = [(b"a", b"old"), (b"b", b"x"), (b"c", b"y")]
    assert list(merge_sorted([newer, older])) == [(b"a", b"new"), (b"b", b"x"), (b"c", None)]
    assert list(merge_sorted([newer, older], drop_tombstones=True)) == [
        (b"a", b"new"),
        (b"b", b"x"),
    ]
