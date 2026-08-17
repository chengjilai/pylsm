#!/usr/bin/env python3
"""pylsm — a log-structured merge-tree key/value store, pure stdlib.

SPDX-License-Identifier: Apache-2.0

CLI: put/get/delete/scan/flush/compact over a data directory.
"""

import argparse
import sys

from .lsm import LSMTree


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pylsm", description=__doc__)
    ap.add_argument("--dir", default=".pylsm", help="data directory")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("put", help="store a value")
    p.add_argument("key")
    p.add_argument("value")

    p = sub.add_parser("get", help="read a value")
    p.add_argument("key")

    p = sub.add_parser("delete", help="remove a key")
    p.add_argument("key")

    p = sub.add_parser("scan", help="list keys in [start, end]")
    p.add_argument("--start", default=None)
    p.add_argument("--end", default=None)

    p = sub.add_parser("flush", help="force the memtable to disk")
    p.add_argument("--reason", default="manual")

    p = sub.add_parser("stats", help="print engine statistics")
    a = ap.parse_args(argv)

    t = LSMTree(a.dir, quiet=True)
    if a.cmd == "put":
        t.put(a.key, a.value)
        print(f"put {a.key} = {a.value}")
    elif a.cmd == "get":
        kind, value, source = t.get(a.key)
        if kind == "value":
            print(value)
        else:
            print(f"missing ({kind})", file=sys.stderr)
            return 1
    elif a.cmd == "delete":
        t.delete(a.key)
        print(f"deleted {a.key}")
    elif a.cmd == "scan":
        for k, v in t.scan(start=a.start, end=a.end):
            print(f"{k}\t{v}")
    elif a.cmd == "flush":
        t.flush(a.reason)
        print("flushed")
    elif a.cmd == "stats":
        for k, v in sorted(t.stats.items()):
            print(f"{k}: {v}")
    t.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
