"""Exercise independent verification without using production snapshots."""

import struct
import sys
import unittest
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import audit


def terms(payload, legacy=False):
    offset = "<QQ" if legacy else "<II"
    version = b"TS01" if legacy else b"TS02"
    base = 12 + struct.calcsize(offset)
    return (
        version
        + struct.pack("<Q", 1)
        + struct.pack(offset, base, base + len(payload))
        + payload
    )


class SnapshotAudit(unittest.TestCase):
    def test_dictionary_formats(self):
        self.assertEqual(
            audit.dictionary(terms(b"\x01a\x00\x10\x01\x01", True), 2), (1, 2)
        )
        self.assertEqual(
            audit.dictionary(terms(b"\x01a\x00\x98\x10\xd9\x80\x10"), 2065), (1, 3)
        )

    def test_malformed_dictionary(self):
        for payload in (
            b"",
            b"\x01a",
            b"\x01a\xde",
            b"\x01a\x10\x10",
            b"\x01a\x99",
            b"\x01a\x13",
            b"\x01a\xff",
            b"\x80\x00abc",
        ):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                audit.dictionary(terms(payload), 3)

    def test_metadata_frames(self):
        raw = b"x" * 4096
        frame = b"\xff\x01" + struct.pack("<I", len(raw)) + zlib.compress(raw)
        column = struct.pack("<Q", len(frame)) + frame
        blob = b"MET2" + column * 5
        audit.metadata(blob)
        for corrupt in (blob[:-1], blob + b"x", blob[:-1] + bytes([blob[-1] ^ 1])):
            with self.assertRaises((ValueError, zlib.error)):
                audit.metadata(corrupt)
