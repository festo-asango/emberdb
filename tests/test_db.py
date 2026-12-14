import random

import pytest

from emberdb import EmberDB, Options
from emberdb.cli import run_command


def small(**kw):
    return Options(memtable_limit_bytes=kw.pop("limit", 2048), compaction_trigger=kw.pop("trig", 3))


def test_basic_crud(tmp_path):
    with EmberDB(tmp_path) as db:
        db.put("name", "ember")
        assert db.get("name") == b"ember"
        db.put("name", "fire")
        assert db.get("name") == b"fire"
        db.delete("name")
        assert db.get("name") is None
        assert "name" not in db


def test_recovers_unflushed_writes_from_wal(tmp_path):
    db = EmberDB(tmp_path)
    db.put("k", "v")
    db.delete("gone")
    db._wal._fh.flush()
    # no close(): simulate the process being killed
    db2 = EmberDB(tmp_path)
    assert db2.get("k") == b"v"
    db2.close()


def test_persists_across_flush_and_reopen(tmp_path):
    with EmberDB(tmp_path, small()) as db:
        for i in range(2000):
            db.put(f"key{i:05d}", f"value-{i}")
        assert db.stats.flushes > 0
        assert db.stats.compactions > 0
    with EmberDB(tmp_path, small()) as db:
        assert db.get("key00000") == b"value-0"
        assert db.get("key01999") == b"value-1999"


def test_delete_shadows_value_on_disk(tmp_path):
    with EmberDB(tmp_path) as db:
        db.put("a", "1")
        db.flush()
        db.delete("a")
        assert db.get("a") is None
        db.flush()
        assert db.get("a") is None
        db.compact()
        assert db.get("a") is None
        assert db.info()["sstables"] == []


def test_scan_ranges_and_prefix(tmp_path):
    with EmberDB(tmp_path, small(limit=512)) as db:
        for i in range(300):
            db.put(f"user:{i:03d}", str(i))
            db.put(f"order:{i:03d}", str(i))
        db.delete("user:005")
        users = list(db.scan(prefix="user:"))
        assert len(users) == 299
        assert users[0] == (b"user:000", b"0")
        window = [k for k, _ in db.scan("order:010", "order:013")]
        assert window == [b"order:010", b"order:011", b"order:012"]


@pytest.mark.parametrize("seed", [0, 1, 2])
def test_randomized_against_dict_model(tmp_path, seed):
    """Drive the DB with random ops and compare every read to a plain dict."""
    rng = random.Random(seed)
    model: dict[bytes, bytes] = {}
    db = EmberDB(tmp_path, small(limit=1024, trig=3))
    for step in range(3000):
        key = f"k{rng.randrange(400):04d}".encode()
        op = rng.random()
        if op < 0.55:
            val = f"v{step}".encode()
            db.put(key, val)
            model[key] = val
        elif op < 0.75:
            db.delete(key)
            model.pop(key, None)
        else:
            assert db.get(key) == model.get(key)
        if step % 997 == 0:  # occasionally reopen
            db.close()
            db = EmberDB(tmp_path, small(limit=1024, trig=3))
    assert dict(db.scan()) == dict(sorted(model.items()))
    db.compact()
    assert dict(db.scan()) == dict(sorted(model.items()))
    db.close()


def test_cli(tmp_path, capsys):
    with EmberDB(tmp_path) as db:
        run_command(db, ["put", "x", "1"])
        run_command(db, ["get", "x"])
        run_command(db, ["get", "missing"])
    out = capsys.readouterr().out.splitlines()
    assert out == ["OK", "1", "(nil)"]


def test_rejects_bad_types(tmp_path):
    with EmberDB(tmp_path) as db, pytest.raises(TypeError):
        db.put(1, "x")  # type: ignore[arg-type]
