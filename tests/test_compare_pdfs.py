"""Synthetic PDF cache rows, including placeholders and malformed frames."""

import json
import struct
import subprocess
import sys
import tempfile
import unittest
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import compare_pdfs as pdf


def table(rows):
    offsets = [8 * (len(rows) + 1)]
    for row in rows:
        offsets.append(offsets[-1] + len(row))
    return struct.pack(f"<{len(offsets)}Q", *offsets) + b"".join(rows)


def snapshot(items, root=b"/private-test", magic=b"TAOBLD08"):
    n = len(items)
    names = sorted(items)
    sections = [
        root,
        table([s.encode() for s in names]),
        *[b""] * 5,
        b"".join(bytes([items[k][0]]) * 32 for k in names) + bytes(32),
        table([items[k][1] for k in names]),
    ]
    positions = [176]
    for s in sections:
        positions.append(positions[-1] + len(s))
    counts = (n, 0, 0, 0, 0, n, 512, 0, 0, 512, 0)
    return magic + struct.pack("<21Q", *positions, *counts) + b"".join(sections)


def record(text, pages=(), links=(), compress=False):
    raw = json.dumps(
        {"text": text, "ocr": pages, "links": links, "truncated": False}
    ).encode()
    if compress:
        return struct.pack("<BBI", 255, 1, len(raw)) + zlib.compress(raw)
    return raw


class ComparePdfs(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.a = Path(d.name) / "private-alpha.idx"
        self.b = Path(d.name) / "private-beta.idx"

    def test_physical_pages_and_number_retention(self):
        private = "PRIVATE-CONTENT " * 20 + "\f\f\f"
        a = record(private, ["", "Yes 12.00", "No 23"], ["private-link"], True)
        b = record(private, ["", "Yes 12.01", ""], [], True)
        self.a.write_bytes(snapshot({"private.pdf": (1, a)}))
        self.b.write_bytes(snapshot({"private.pdf": (1, b)}, magic=b"TAOBLD10"))
        out = pdf.compare(self.a, self.b)
        self.assertNotIn("private", json.dumps(out).lower())
        self.assertEqual(out["baseline"]["pages"], 3)
        self.assertEqual(out["baseline"]["native_text_pages"], 1)
        self.assertEqual(out["baseline"]["ocr_attempts_in_native_grid"], 2)
        self.assertEqual(out["candidate_minus_baseline"]["pages_with_text"], -1)
        self.assertEqual(out["documents"]["links_removed"], 1)
        self.assertEqual(out["same_revision_page_text"]["unchanged_nonblank"], 1)
        ocr = out["same_revision_ocr_only"]
        self.assertEqual(ocr["numbers_before"], 2)
        self.assertEqual(ocr["numbers_shared"], 0)
        self.assertEqual(ocr["text_lost"], 1)
        self.assertEqual(ocr["changed_nonblank"], 1)
        self.assertEqual(ocr["numbers_sequence_changed_pages"], 2)

    def test_revision_exclusions_and_empty_records(self):
        x = record("alpha")
        self.a.write_bytes(
            snapshot({"a.pdf": (1, x), "b.pdf": (1, b""), "c.pdf": (1, x)})
        )
        self.b.write_bytes(
            snapshot({"a.pdf": (2, b""), "b.pdf": (1, x), "d.pdf": (1, x)})
        )
        out = pdf.compare(self.a, self.b)
        self.assertEqual(out["documents"]["changed_revision_excluded"], 1)
        self.assertEqual(out["documents"]["same_revision"], 1)
        self.assertEqual(out["documents"]["removed"], 1)
        self.assertEqual(out["documents"]["added"], 1)
        self.assertEqual(out["documents"]["documents_gaining_text"], 1)
        self.assertEqual(out["same_revision_page_text"]["text_lost"], 0)
        self.assertIsNone(out["same_revision_ocr_only"]["tokens_retained_fraction"])

    def test_page_local_overlap_and_duplicates(self):
        self.a.write_bytes(snapshot({"a.PDF": (1, record("A A\fB\f"))}))
        self.b.write_bytes(snapshot({"a.PDF": (1, record("Ｂ\fＡ A\f"))}))
        out = pdf.compare(self.a, self.b)["same_revision_page_text"]
        self.assertEqual(out["tokens_before"], 3)
        self.assertEqual(out["tokens_after"], 3)
        self.assertEqual(out["tokens_shared"], 0)
        self.b.write_bytes(snapshot({"a.PDF": (1, record("Ａ\fb\f"))}))
        out = pdf.compare(self.a, self.b)["same_revision_page_text"]
        self.assertEqual(out["tokens_shared"], 2)
        self.assertEqual(out["tokens_retained_fraction"], 0.666667)

    def test_corruption_wrong_root_and_safe_error(self):
        self.a.write_bytes(snapshot({}))
        for bad in (
            snapshot({}, root=b"other"),
            snapshot({})[:-1],
            snapshot({"a.pdf": (1, b"\xff\x01private")}),
        ):
            self.b.write_bytes(bad)
            with self.assertRaises((ValueError, zlib.error)):
                pdf.compare(self.a, self.b)
        proc = subprocess.run(
            [
                sys.executable,
                "-B",
                pdf.__file__,
                "--baseline",
                self.a,
                "--candidate",
                self.b,
            ],
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertNotIn(b"private", proc.stderr + proc.stdout)
        self.assertNotIn(b"Traceback", proc.stderr)
