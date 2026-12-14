"""Command-line interface and interactive shell for emberdb.

emberdb ./data put user:1 '{"name": "Ada"}'
emberdb ./data get user:1
emberdb ./data scan --prefix user:
emberdb ./data shell
"""

from __future__ import annotations

import argparse
import json
import shlex
import sys

from .db import EmberDB


def _show(b: bytes | None) -> str:
    if b is None:
        return "(nil)"
    try:
        return b.decode("utf-8")
    except UnicodeDecodeError:
        return repr(b)


def run_command(db: EmberDB, argv: list[str], out=None) -> int:
    out = out or sys.stdout
    if not argv:
        return 0
    cmd, *args = argv
    if cmd == "put" and len(args) == 2:
        db.put(args[0], args[1])
        print("OK", file=out)
    elif cmd == "get" and len(args) == 1:
        print(_show(db.get(args[0])), file=out)
    elif cmd in ("del", "delete") and len(args) == 1:
        db.delete(args[0])
        print("OK", file=out)
    elif cmd == "scan":
        p = argparse.ArgumentParser(prog="scan", add_help=False)
        p.add_argument("--start")
        p.add_argument("--end")
        p.add_argument("--prefix")
        p.add_argument("--limit", type=int, default=100)
        ns = p.parse_args(args)
        for i, (k, v) in enumerate(db.scan(ns.start, ns.end, prefix=ns.prefix)):
            if i >= ns.limit:
                break
            print(f"{_show(k)}\t{_show(v)}", file=out)
    elif cmd == "flush":
        db.flush()
        print("OK", file=out)
    elif cmd == "compact":
        db.compact()
        print("OK", file=out)
    elif cmd in ("info", "stats"):
        print(json.dumps(db.info(), indent=2), file=out)
    else:
        print(f"unknown command: {' '.join(argv)}", file=out)
        return 2
    return 0


def shell(db: EmberDB) -> None:
    print("emberdb shell. Commands: put get del scan flush compact info quit")
    while True:
        try:
            line = input("ember> ")
        except (EOFError, KeyboardInterrupt):
            print()
            break
        argv = shlex.split(line)
        if argv[:1] in (["quit"], ["exit"]):
            break
        run_command(db, argv)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="emberdb", description="LSM-tree key/value store")
    parser.add_argument("path", help="database directory")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="command (default: shell)")
    ns = parser.parse_args(argv)
    with EmberDB(ns.path) as db:
        if not ns.command or ns.command == ["shell"]:
            shell(db)
            return 0
        return run_command(db, ns.command)


if __name__ == "__main__":
    raise SystemExit(main())
