"""Synthetic snapshots for the independent format and graph comparator."""

from __future__ import annotations

import json
import sqlite3
import struct
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import parity


def table(parts):
    at = [8 * (len(parts) + 1)]
    for p in parts:
        at.append(at[-1] + len(p))
    return struct.pack(f"<{len(at)}Q", *at) + b"".join(parts)


def snapshot(vault, incoming=(0, 0)):
    sections = [
        str(vault).encode(),
        table([b"a.md", b"b.md"]),
        table(
            [
                struct.pack(f"<{len(c)}Q", *c)
                for c in [(0, 2, 2), (0, 1), (0, 1, 2), incoming]
            ]
        ),
        *([b""] * 6),
    ]
    positions = [parity.HEADER]
    for s in sections:
        positions.append(positions[-1] + len(s))
    return (
        b"TAOBLD05"
        + struct.pack("<13Q", *positions, 2, 2, 2)
        + bytes(64)
        + b"".join(sections)
    )


class TestParity(unittest.TestCase):
    def test_compare_deduplicated_edges_and_self_link(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / "example.bin"
            path.write_bytes(snapshot(root))
            (root / ".tao").mkdir()
            with closing(sqlite3.connect(root / ".tao/index.sqlite")) as db:
                db.executescript("""CREATE TABLE files(file_id, normalized_path);
                INSERT INTO files VALUES (1,'a.md'),(2,'b.md');
                CREATE TABLE links(source_file_id,resolved_file_id,is_unresolved);
                INSERT INTO links VALUES(1,1,0),(1,2,0),(1,2,0),(2,NULL,1);""")
            a, b = parity.rust(root), parity.blood(path, root)
            self.assertEqual(a, b)
            self.assertEqual(len(a[1]), 2)
            report, _ = parity.compare(a, b)
            self.assertTrue(report["exact_match"])
            self.assertNotIn("a.md", json.dumps(report))

    def test_corrupt_index_or_wrong_root_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / "example.bin"
            for data in [
                snapshot(root, (0, 1)),
                snapshot(root / "different"),
                snapshot(root)[:-1],
                snapshot(root, (0, 20)),
                b"",
            ]:
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    parity.blood(path, root)

    def test_differences_private_only(self):
        left = ({"secret"}, {("secret", "secret")})
        right = ({"other"}, set())
        report, diff = parity.compare(left, right)
        self.assertNotIn("secret", json.dumps(report))
        self.assertFalse(report["exact_match"])
        with (
            tempfile.TemporaryDirectory() as temp,
            patch.object(parity, "LOCAL", Path(temp) / ".local"),
        ):
            path = parity.LOCAL / parity.save_private(diff)
            self.assertIn("secret", path.read_text())
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertNotEqual(path, parity.LOCAL / parity.save_private(diff))
            parity.LOCAL.chmod(0o755)
            with self.assertRaises(ValueError):
                parity.save_private(diff)


if __name__ == "__main__":
    unittest.main()
