#!/usr/bin/env python3
"""Compare exact file paths and directed edge sets. Never index or edit either vault.

Rust keeps every occurrence, Blood merges repeated targets per source. The graph
comparison uses unique ordered pairs, keeping self-links. It checks the Blood
transpose independently. Equal sets do not prove either parser infallible.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import struct
import sys
import tempfile
from contextlib import closing
from itertools import pairwise
from pathlib import Path

LOCAL = Path(__file__).resolve().parents[1] / ".local"
MAGIC = b"TAOBLD05"
MAGICS = (
    MAGIC,
    b"TAOBLD06",
    b"TAOBLD07",
    b"TAOBLD08",
    b"TAOBLD09",
    b"TAOBLD10",
    b"TAOBLD11",
)
HEADER = 176
TABLES = 9
U64 = struct.Struct("<Q")


def check(ok):
    if not ok:
        raise ValueError("Unexpected index format, root, or graph")


def offsets(data, count):
    end = 8 * (count + 1)
    check(end <= len(data))
    raw = [n for (n,) in U64.iter_unpack(data[:end])]
    check(raw[0] == end and raw[-1] == len(data))
    check(all(a <= b for a, b in pairwise(raw)))
    return raw


def pairs(names, offsets, ids):
    n = len(names)
    check(len(offsets) == n + 1 and offsets[0] == 0 and offsets[-1] == len(ids))
    for i in range(n):
        check(offsets[i] <= offsets[i + 1] <= len(ids))
        previous = -1
        for j in range(offsets[i], offsets[i + 1]):
            target = ids[j]
            check(previous < target < n)
            yield names[i], names[target]
            previous = target


def blood(path, vault):
    # Read only the header and first three sections. The rest may contain
    # private terms and document extraction caches unrelated to this test.
    with path.open("rb") as stream:
        header = stream.read(HEADER)
        check(len(header) == HEADER and header[:8] in MAGICS)
        at = struct.unpack_from("<10Q", header, 8)
        check(at[0] == HEADER and at[TABLES] == os.fstat(stream.fileno()).st_size)
        check(all(a <= b for a, b in pairwise(at)))
        n = U64.unpack_from(header, 88)[0]
        check(stream.read(at[1] - at[0]).decode() == str(vault))
        table = stream.read(at[2] - at[1])
        graph = stream.read(at[3] - at[2])
        check(len(table) == at[2] - at[1] and len(graph) == at[3] - at[2])

    rows = offsets(table, n)
    names = [table[a:b].decode() for a, b in pairwise(rows)]
    check(all(names) and all(a < b for a, b in pairwise(names)))
    columns = offsets(graph, 4)
    out_rows, out_ids, in_rows, in_ids = (
        [x for (x,) in U64.iter_unpack(graph[a:b])] for a, b in pairwise(columns)
    )
    forward = set(pairs(names, out_rows, out_ids))
    check(len(in_ids) == len(out_ids) == U64.unpack_from(header, 104)[0])
    check(all((dst, src) in forward for src, dst in pairs(names, in_rows, in_ids)))
    return set(names), forward


def rust(vault):
    uri = (vault / ".tao/index.sqlite").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        paths = dict(db.execute("SELECT file_id, normalized_path FROM files"))
        resolved = db.execute(
            "SELECT source_file_id, resolved_file_id FROM links WHERE is_unresolved=0"
        )
        links = {(paths[a], paths[b]) for a, b in resolved}
        check(len(set(paths.values())) == len(paths))
        return set(paths.values()), links


def compare(left, right):
    report, private = {}, {}
    for name, a, b in zip(("files", "directed_pairs"), left, right):
        report[name] = {
            "rust": len(a),
            "blood": len(b),
            "common": len(a & b),
            "rust_only": len(a - b),
            "blood_only": len(b - a),
        }
        private[name] = {"rust_only": sorted(a - b), "blood_only": sorted(b - a)}
    report["transpose_valid"] = True
    report["exact_match"] = left == right
    return report, private


def save_private(diff):
    # Only create fresh, user-readable files under this checkout's private directory.
    LOCAL.mkdir(mode=0o700, exist_ok=True)
    check(
        not LOCAL.is_symlink()
        and LOCAL.stat().st_uid == os.getuid()
        and LOCAL.stat().st_mode & 0o077 == 0
    )
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=LOCAL,
        prefix="parity-",
        suffix=".json",
        delete=False,
    ) as f:
        os.fchmod(f.fileno(), 0o600)
        json.dump(diff, f, ensure_ascii=False, indent=2)
        return Path(f.name).name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-vault", type=Path, required=True)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument(
        "--private",
        action="store_true",
        help="Write mismatched paths and pairs to a fresh mode-0600 file under .local",
    )
    args = parser.parse_args()
    vault = args.live_vault.resolve()
    report, diff = compare(rust(vault), blood(args.index, vault))
    if args.private and not report["exact_match"]:
        report["private_file"] = save_private(diff)
    print(json.dumps(report, indent=2))
    return 0 if report["exact_match"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KeyError, OSError, ValueError, OverflowError, sqlite3.Error, struct.error):
        print(
            "Could not validate both index snapshots. Verify root, format and adjacency.",
            file=sys.stderr,
        )
        sys.exit(2)
