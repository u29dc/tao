"""End-to-end PDF tests. All source documents and indexes are synthetic and temporary."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import unittest
import zlib
from pathlib import Path

CLI = Path(__file__).resolve().parents[1] / "build/tao"
SOURCE = "papers/Meeting $1; (draft).pdf"
FIRST = "https://example.invalid/one#section"
SECOND = "https://example.invalid/two"
REMOTE = "../manual.pdf"


def assemble(objects: list[bytes]) -> bytes:
    data = bytearray(b"%PDF-1.5\n")
    rows = [b"0000000000 65535 f \n"]
    for i, body in enumerate(objects, 1):
        rows.append(f"{len(data):010d} 00000 n \n".encode())
        data.extend(f"{i} 0 obj\n".encode() + body + b"\nendobj\n")
    offset, size = len(data), len(rows)
    data.extend(f"xref\n0 {size}\n".encode() + b"".join(rows))
    data.extend(
        f"trailer\n<< /Root 1 0 R /Size {size} >>\nstartxref\n{offset}\n%%EOF\n".encode()
    )
    return bytes(data)


def stream(payload: bytes, attrs: str = "") -> bytes:
    blob = zlib.compress(payload)
    return (
        f"<< {attrs} /Length {len(blob)} /Filter /FlateDecode >>\nstream\n".encode()
        + blob
        + b"\nendstream"
    )


def native(word: str = "Lighthouse") -> bytes:
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R 4 0 R] /Count 2 >>",
    ]
    for i, references in enumerate(("8 0 R 10 0 R 11 0 R", "9 0 R")):
        objects.append(
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 700 900] "
            f"/Resources << /Font << /F1 7 0 R >> >> /Annots [{references}] /Contents {5 + i} 0 R >>".encode()
        )
    for label in (word, "Orchard"):
        objects.append(
            stream(f"BT /F1 26 Tf 50 800 Td ({label} report) Tj ET\n".encode())
        )
    objects.append(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
    for action in (
        f"/S /URI /URI ({FIRST})",
        f"/S /URI /URI <{SECOND.encode().hex()}>",
        f"/S /GoToR /F ({REMOTE}) /D [0 /Fit]",
        "/S /Launch /F (ignored-action)",
        "/S /URI /URI (https://example.invalid/detached)",
    ):
        objects.append(
            f"<< /Type /Annot /Subtype /Link /Rect [50 790 250 850] /A << {action} >> >>".encode()
        )
    return assemble(objects)


def scanned(path: Path, *, footer=False) -> bytes:
    """Repackage the first rendered page as an image with an optional page number."""
    pgm = subprocess.check_output(
        [
            "pdftoppm",
            "-singlefile",
            "-f",
            "1",
            "-l",
            "1",
            "-gray",
            "-scale-to",
            "1800",
            path,
        ],
        timeout=15,
    )
    magic, dims, maximum, pixels = pgm.split(b"\n", 3)
    width, height = map(int, dims.split())
    if magic != b"P5" or maximum != b"255" or len(pixels) != width * height:
        raise ValueError("unexpected Poppler grayscale output")
    caption = b"BT /F1 12 Tf 320 30 Td (42) Tj ET" if footer else b""
    return assemble(
        [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 700 900] /Resources << /XObject << /Im 5 0 R >> /Font << /F1 6 0 R >> >> /Contents 4 0 R >>",
            stream(b"q 700 0 0 900 0 0 cm /Im Do Q\n" + caption),
            stream(
                pixels,
                f"/Type /XObject /Subtype /Image /Width {width} /Height {height} /ColorSpace /DeviceGray /BitsPerComponent 8",
            ),
            b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        ]
    )


@unittest.skipUnless(CLI.is_file(), "build tao first")
@unittest.skipUnless(shutil.which("pdftotext"), "requires Poppler")
class TestPdf(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.work = Path(temporary.name)
        self.vault = self.work / "vault"
        self.pdf = self.vault / SOURCE
        self.pdf.parent.mkdir(parents=True)
        self.pdf.write_bytes(native())
        self.command = [CLI, "--vault-root", self.vault, "--index", self.work / "index"]

    def cli(self, *args, reject=False, path=None):
        env = os.environ.copy()
        if path is not None:
            env["PATH"] = str(path)
        result = subprocess.run(
            [*self.command, *args],
            cwd=self.work,
            check=False,
            capture_output=True,
            timeout=35,
            env=env,
        )
        self.assertEqual(
            result.returncode, 2 if reject else 0, (result.stdout, result.stderr)
        )
        row = json.loads(result.stdout)
        self.assertEqual(row["ok"], not reject)
        return None if reject else row["data"]

    def read(self, *args, **kwargs):
        return self.cli("doc", "read", "--path", SOURCE, *args, **kwargs)

    def index(self, pages=2, **kwargs):
        return self.cli("vault", "reindex", "--pdf-pages", str(pages), **kwargs)[
            "stats"
        ]

    def test_classic_links_are_inert_and_graph_resolves_local_target(self):
        (self.vault / "manual.pdf").write_bytes(native("Manual"))
        # Run with only pdftotext available. The link parser must work independently.
        tools = self.work / "tools"
        tools.mkdir()
        (tools / "pdftotext").symlink_to(shutil.which("pdftotext"))
        marker = self.work / "launched"
        trap = tools / "ignored-action"
        trap.write_text("#!/bin/sh\n: > launched\n")
        trap.chmod(0o700)
        self.assertEqual(self.index(path=tools)["unreadable"], 0)
        self.assertEqual(self.read(path=tools)["links"], [FIRST, REMOTE, SECOND])
        self.assertFalse(marker.exists())
        edges = self.cli("graph", "links", "--path", SOURCE, "--direction", "outgoing")
        self.assertEqual(edges["items"], [{"path": "manual.pdf"}])
        evidence = self.cli("graph", "evidence", "--path", SOURCE)["items"]
        self.assertCountEqual(
            [x["status"] for x in evidence], ["external", "resolved", "external"]
        )

    def test_deep_index_keeps_default_read_cached(self):
        self.index(512)
        self.assertTrue(self.read(path=self.work)["cached"])
        hit = self.cli("search", "Orchard", "--snippets", path=self.work)["items"][0]
        self.assertEqual(hit["page"], 2)
        self.assertIn("Orchard", hit["snippet"])

    def test_cached_search_and_page_windows(self):
        self.assertEqual(self.index(1)["pdf_truncated"], 1)
        first = self.read(path=self.work)
        self.assertTrue(first["cached"] and first["more_pages_or_bytes"])
        self.assertIn("Lighthouse", first["content"])
        self.assertNotIn("Orchard", first["content"])
        self.assertEqual(first["links"], [FIRST, REMOTE])
        hits = self.cli("search", "Lighthouse", "--ext", "pdf", path=self.work)
        self.assertEqual(hits["items"], [{"path": SOURCE}])
        self.assertEqual(self.cli("search", "Orchard")["items"], [])
        second = self.read("--page", "2", "--pages", "1")
        self.assertFalse(second["cached"] or second["more_pages_or_bytes"])
        self.assertEqual(second["links"], [SECOND])
        self.assertIn("Orchard", second["content"])
        self.assertNotIn("Lighthouse", second["content"])
        self.read("--page", "0", reject=True)
        self.read("--pages", "257", reject=True)

    def test_revision_prevents_stale_cache_and_mixed_windows(self):
        self.index()
        first = self.read("--max-bytes", "5")
        continuation = [
            "--offset",
            str(first["next_offset"]),
            "--revision",
            first["revision"],
        ]
        self.assertIn(
            "Lighthouse", first["content"] + self.read(*continuation)["content"]
        )
        self.pdf.write_bytes(native("ChangedEdition"))
        self.read(*continuation, reject=True)
        self.read("--offset", "5", reject=True)
        fresh = self.read()
        self.assertNotEqual(fresh["revision"], first["revision"])
        self.assertFalse(fresh["index_current"] or fresh["cached"])
        self.assertIn("ChangedEdition", fresh["content"])
        self.index()
        self.assertTrue(self.read(path=self.work)["cached"])
        self.assertEqual(self.cli("search", "Lighthouse")["items"], [])
        self.assertEqual(
            self.cli("search", "ChangedEdition")["items"], [{"path": SOURCE}]
        )

    def test_mixed_batches_keep_documents_in_order_and_fail_individually(self):
        expected = {}
        for i in range(11):
            word = f"Beacons{i:02}"
            name = f"batch{i:02}.pdf"
            (self.vault / name).write_bytes(native(word))
            expected[word] = name
        (self.vault / "batch05broken.pdf").write_bytes(b"%PDF-1.5\ntruncated")
        (self.vault / "batch08.md").write_text("# Included")
        stats = self.index()
        self.assertEqual(stats["pdfs"], 13)
        self.assertEqual(stats["unreadable"], 1)
        for word, name in expected.items():
            with self.subTest(name=name):
                cached = self.cli("doc", "read", "--path", name, path=self.work)
                self.assertTrue(cached["cached"])
                self.assertIn(word, cached["content"])
        self.assertEqual(self.index()["unreadable"], 1)
        (self.vault / "batch05broken.pdf").write_bytes(native("Repaired"))
        self.assertEqual(self.index()["unreadable"], 0)
        self.assertEqual(
            self.cli("search", "Repaired")["items"], [{"path": "batch05broken.pdf"}]
        )

    @unittest.skipUnless(shutil.which("qpdf"), "requires QPDF")
    def test_compressed_objects(self):
        packed = self.work / "packed.pdf"
        subprocess.run(
            ["qpdf", "--object-streams=generate", self.pdf, packed],
            check=True,
            timeout=15,
        )
        packed.replace(self.pdf)
        self.index()
        self.assertEqual(self.read()["links"], [FIRST, REMOTE, SECOND])

    @unittest.skipUnless(
        shutil.which("pdftoppm") and shutil.which("tesseract"),
        "requires pdftoppm and Tesseract",
    )
    def test_explicit_ocr_of_image_only_scan(self):
        if (
            "eng"
            not in subprocess.check_output(
                ["tesseract", "--list-langs"], text=True, timeout=10
            ).splitlines()
        ):
            self.skipTest("English OCR model unavailable")
        self.pdf.write_bytes(scanned(self.pdf))
        stats = self.index()
        self.assertEqual(stats["pdf_no_text"], 1)
        self.assertTrue(self.read()["needs_ocr"])
        self.assertEqual(
            self.cli("graph", "audit", "--kind", "missing_text")["total"], 1
        )
        self.assertEqual(
            self.cli("graph", "audit", "--kind", "ocr_partial")["total"], 1
        )
        result = self.read("--page", "1", "--ocr")
        self.assertTrue(result["ocr_unverified"])
        self.assertIn("lighthouse", result["content"].lower())
        self.read("--ocr", "--pages", "2", reject=True)
        self.assertTrue(self.read()["needs_ocr"])
        if "ocr_page_limit" in stats:
            indexed = self.cli(
                "vault", "reindex", "--pdf-pages", "2", "--ocr-pages", "1"
            )
            self.assertEqual(indexed["stats"]["ocr_indexed"], 1)
            self.assertEqual(
                self.cli("graph", "audit", "--kind", "missing_text")["total"], 0
            )
            self.assertEqual(
                self.cli("graph", "audit", "--kind", "ocr_partial")["total"], 0
            )
            seen = self.cli("search", "lighthouse", path=self.work)["items"]
            self.assertEqual(seen, [{"path": SOURCE, "ocr_unverified": True}])
            self.assertIn(
                "lighthouse", self.read("--ocr", path=self.work)["content"].lower()
            )


if __name__ == "__main__":
    unittest.main()
