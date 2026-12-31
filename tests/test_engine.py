"""Verify the installed workflow using only generated, private test files."""

import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from test_pdf import FIRST, REMOTE, SECOND, native, scanned

REPO = Path(__file__).resolve().parents[1]
CLI = REPO / "tao"
WORKER = REPO / "build/tao-pages"


class Engine(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.root = self.home / "test ; vault"
        self.root.mkdir()
        self.idx = self.home / "test.idx"
        self.a = self.root / "A.md"
        self.a.write_text("# Start\n[[B]]\n" * 40)
        self.b = self.root / "B.md"
        self.b.write_text("# Before\n[[C]]\n")
        (self.root / "C.md").write_text("End.")
        self.flags = ["--vault-root", self.root, "--index", self.idx]

    def cli(self, *args, watch=False, reject=False):
        result = subprocess.run(
            [CLI, *self.flags, *args],
            capture_output=True,
            cwd=self.home,
            check=False,
            env={**os.environ, "TAO_WATCHED": str(int(watch))},
            timeout=120,
        )
        self.assertEqual(
            result.returncode, 2 if reject else 0, (args, result.stdout, result.stderr)
        )
        data = json.loads(result.stdout)
        self.assertEqual(data["ok"], not reject)
        return data.get("data")

    def build(self, *args, **opts):
        return self.cli("vault", "reindex", *args, **opts)

    def test_duplicate_payload_survives_owner_removal_and_row_renumbering(self):
        copies = [self.root / name for name in ("d.pdf", "e.pdf", "f.pdf")]
        for pdf in copies:
            pdf.write_bytes(native())
        self.build("--pdf-pages", "2")
        encoded = self.idx.read_bytes()
        from compression import zstd

        self.assertEqual(encoded[:8], b"TAORS005")
        count = struct.unpack_from("<I", encoded, 8)[0]
        sizes = [
            struct.unpack_from("<I", encoded, 16 + i * 12)[0] for i in range(count)
        ]
        start = 16 + count * 12 + sum(sizes[:7])
        refs = zstd.decompress(encoded[start : start + sizes[7]])
        self.assertEqual(len(refs), 6 * 12)
        self.assertNotEqual(refs[36:48], bytes(12))
        self.assertEqual(refs[36:48] * 3, refs[36:])
        copies[0].unlink()
        (self.root / "00.md").write_text("[[f.pdf]]")
        copies[1].write_bytes(native("Brook"))
        self.build()
        self.assertIn(
            "Lighthouse", self.cli("doc", "read", "--path", "f.pdf")["content"]
        )
        self.assertEqual(self.cli("search", "lighthouse")["items"], [{"path": "f.pdf"}])
        self.assertEqual(self.cli("search", "brook")["items"], [{"path": "e.pdf"}])
        changed = self.idx.read_bytes()
        self.build("--force")
        self.assertEqual(self.idx.read_bytes(), changed)

    @unittest.skipUnless(WORKER.is_file(), "Requires macOS worker")
    def test_ocr_policy_is_persistent_and_explicit(self):
        self.build("--ocr-mode", "quick", reject=True)
        self.build("--ocr-mode", "fastest", reject=True)
        (self.root / "example.pdf").write_bytes(native())
        first = self.build(
            "--pdf-pages", "2", "--ocr-pages", "2", "--ocr-mode", "quick"
        )
        self.assertTrue(first["quick_ocr"])
        self.a.write_text("a later edit")
        self.assertTrue(self.build()["quick_ocr"])
        self.assertFalse(self.build()["rebuilt"])
        precise = self.build("--ocr-mode", "accurate")
        self.assertTrue(precise["rebuilt"])
        self.assertFalse(precise["quick_ocr"])
        self.cli("health", "--ocr-mode", "quick", reject=True)

    @unittest.skipUnless(
        WORKER.is_file() and shutil.which("pdftoppm"), "Requires Vision"
    )
    def test_scan_with_native_page_number_keeps_both_layers(self):
        pdf = self.home / "original.pdf"
        pdf.write_bytes(native())
        scan = self.root / "numbered.pdf"
        scan.write_bytes(scanned(pdf, footer=True))
        for mode in ("accurate", "quick"):
            self.build("--pdf-pages", "1", "--ocr-pages", "1", "--ocr-mode", mode)
            native_row = self.cli("doc", "read", "--path", scan.name)
            self.assertEqual(native_row["content"].strip(), "42")
            self.assertEqual(native_row["ocr_pages_attempted"], 1)
            self.assertIn(
                "lighthouse",
                self.cli("doc", "read", "--path", scan.name, "--ocr")[
                    "content"
                ].lower(),
            )
            row = self.cli("search", "lighthouse", "--snippets")["items"][0]
            self.assertIn("lighthouse", row["snippet"].lower())
            self.assertTrue(row["ocr_unverified"])
            self.assertEqual(row["page"], 1)
            self.assertEqual(row.get("quick_ocr", False), mode == "quick")
            saved = self.cli("doc", "read", "--path", scan.name, "--ocr")
            self.assertEqual(saved.get("quick_ocr", False), mode == "quick")

    def test_incremental_exact_and_no_stale_results(self):
        self.build()
        self.b.write_text("---\naliases: [harbour]\n---\n# After\n[[C]]\n")
        (self.root / "00.md").write_text("[[harbour]]\n")
        self.a.unlink()
        self.assertEqual(self.cli("validate", "00.md")["checked"], 1)
        self.assertTrue(self.build()["rebuilt"])
        delta = self.idx.read_bytes()
        self.assertEqual(self.cli("search", "Before")["items"], [])
        self.assertEqual(
            self.cli("graph", "links", "--path", "00.md")["items"], [{"path": "B.md"}]
        )
        self.assertFalse(self.build()["rebuilt"])
        self.assertTrue(self.build("--force")["rebuilt"])
        self.assertEqual(self.idx.read_bytes(), delta)

    def test_empty_write_retries_keep_last_good_generation(self):
        self.build()
        before = self.idx.read_bytes()
        self.a.write_bytes(b"")
        self.build(watch=True, reject=True)
        self.assertEqual(self.idx.read_bytes(), before)
        self.a.write_text("Settled")
        self.build(watch=True)
        self.assertEqual(self.cli("search", "settled")["items"], [{"path": "A.md"}])

    def test_fragility_and_flags(self):
        self.build()
        for kind, count in (("bridges", 2), ("articulation", 1)):
            rows = self.cli("graph", "audit", "--kind", kind, "--page-size", "1")
            self.assertEqual((rows["total"], len(rows["items"])), (count, 1))
        self.assertEqual(
            self.cli("graph", "audit", "--kind", "bridges", "--scope", "C.md")["total"],
            1,
        )
        self.cli("search", "End", "--no-pii", "--snippets", reject=True)
        self.cli("search", "End", "--include-pii", "--no-pii", reject=True)
        self.cli(
            "graph",
            "audit",
            "--kind",
            "bridges",
            "--limit",
            "1",
            "--page-size",
            "1",
            reject=True,
        )

    @unittest.skipUnless(WORKER.is_file(), "Requires macOS worker")
    def test_worker_handles_invalid_symlinks_without_running_actions(self):
        pdf = self.root / "one.pdf"
        pdf.write_bytes(native())
        alias = self.root / "alias.pdf"
        alias.symlink_to(pdf)
        result = subprocess.run(
            [WORKER, "pdf", "2", "0"],
            input=json.dumps([str(pdf), str(alias), str(self.a)]).encode(),
            capture_output=True,
            check=True,
            timeout=30,
        )
        rows = json.loads(result.stdout)
        self.assertCountEqual(rows[0]["links"], [FIRST, SECOND, REMOTE])
        self.assertEqual(rows[0]["text"].count("\f"), 2)
        self.assertEqual([d["text"] for d in rows[1:]], ["", ""])

    @unittest.skipUnless(
        WORKER.is_file() and shutil.which("pdftoppm"), "Requires Vision and pdftoppm"
    )
    def test_local_pdf_and_explicit_image_ocr(self):
        pdf = self.root / "one.pdf"
        pdf.write_bytes(native())
        scan = self.root / "scan.pdf"
        scan.write_bytes(scanned(pdf))
        subprocess.run(
            [
                "pdftoppm",
                "-singlefile",
                "-png",
                "-scale-to",
                "1500",
                pdf,
                self.root / "sample",
            ],
            check=True,
            timeout=20,
        )
        built = self.build("--pdf-pages", "512", "--ocr-pages", "512")
        self.assertEqual(built["processor"], "local")
        self.assertEqual(built["stats"]["ocr_indexed"], 1)
        self.assertIn(
            "lighthouse",
            self.cli("doc", "read", "--path", "scan.pdf", "--ocr")["content"].lower(),
        )
        self.assertTrue(
            self.cli("doc", "read", "--path", "sample.png")["inventory_only"]
        )
        self.assertIn(
            "lighthouse",
            self.cli("doc", "read", "--path", "sample.png", "--ocr")["content"].lower(),
        )
        self.a.write_text("a later edit\n")
        self.build()
        self.assertTrue(
            self.cli("doc", "read", "--path", "scan.pdf", "--ocr")["ocr_unverified"]
        )
        self.assertEqual(len(self.cli("search", "lighthouse")["items"]), 2)

    @unittest.skipUnless(
        WORKER.is_file() and shutil.which("pdftoppm") and shutil.which("qpdf"),
        "Requires Vision, pdftoppm and qpdf",
    )
    def test_mixed_pages_are_aligned_and_counted(self):
        first = self.home / "native.pdf"
        first.write_bytes(native())
        second = self.home / "scan.pdf"
        second.write_bytes(scanned(first))
        subprocess.run(
            [
                "qpdf",
                "--empty",
                "--pages",
                first,
                "2",
                second,
                "1",
                "--",
                self.root / "mixed.pdf",
            ],
            check=True,
            timeout=20,
        )
        self.build("--pdf-pages", "2", "--ocr-pages", "1")
        audit = ("graph", "audit", "--kind", "ocr_partial")
        self.assertEqual(self.cli(*audit)["total"], 1)
        self.build("--ocr-pages", "2")
        self.assertEqual(self.cli(*audit)["total"], 0)
        args = ("doc", "read", "--path", "mixed.pdf")
        row = self.cli(*args)
        self.assertEqual(row["ocr_pages_attempted"], 1)
        self.assertEqual(row["ocr_pages_remaining"], 0)
        self.assertIn("orchard", row["content"].lower())
        self.assertIn(
            "lighthouse", self.cli(*args, "--page", "2", "--ocr")["content"].lower()
        )
        result = self.cli("search", "lighthouse", "--snippets")["items"][0]
        self.assertEqual(result["page"], 2)

    def test_worker_output_limit_splits_in_order_and_bad_reply_keeps_snapshot(self):
        worker = self.home / "worker"
        worker.write_text(f"""#!{sys.executable}
import json, os, sys
paths = json.load(sys.stdin)
if len(paths) > 1:
    sys.exit(3)
print(json.dumps([dict(text=os.path.basename(paths[0]) + '\\f', ocr=[], links=[], truncated=False)]))
""")
        worker.chmod(0o700)
        names = ["one.pdf", "two.pdf", "three.pdf", "four.pdf", "five.pdf"]
        for name in names:
            (self.root / name).write_bytes(b"synthetic data")

        def run():
            return subprocess.run(
                [
                    REPO / "build/tao",
                    *self.flags,
                    "vault",
                    "reindex",
                    "--force",
                    "--pdf-pages",
                    "2",
                ],
                env={**os.environ, "TAO_PAGES": str(worker)},
                check=False,
                capture_output=True,
                timeout=20,
            )

        self.assertEqual(run().returncode, 0)
        for name in names:
            self.assertEqual(
                self.cli("doc", "read", "--path", name)["content"], name + "\f"
            )
        previous = self.idx.read_bytes()
        worker.write_text("#!/bin/sh\necho '[]'\n")
        self.assertNotEqual(run().returncode, 0)
        self.assertEqual(previous, self.idx.read_bytes())

    @unittest.skipUnless(
        shutil.which("pdftoppm") and shutil.which("tesseract"),
        "Requires portable OCR",
    )
    def test_empty_native_recognition_retries_once_then_reuses(self):
        first = self.home / "source.pdf"
        first.write_bytes(native())
        (self.root / "recognize.pdf").write_bytes(scanned(first))
        worker = self.home / "worker"
        worker.write_text(f"""#!{sys.executable}
import json, sys
assert len(json.load(sys.stdin)) == 1
print(json.dumps([dict(text='\\f', ocr=[''], links=['https://example.invalid'], truncated=False)]))
""")
        worker.chmod(0o700)
        run = [REPO / "build/tao", *self.flags, "vault", "reindex"]
        env = {**os.environ, "TAO_PAGES": str(worker)}
        result = subprocess.check_output(
            [*run, "--pdf-pages", "1", "--ocr-pages", "1"], env=env, timeout=30
        )
        self.assertEqual(json.loads(result)["data"]["stats"]["ocr_indexed"], 1)
        self.assertEqual(
            self.cli("search", "lighthouse")["items"][0]["path"], "recognize.pdf"
        )
        record = self.cli("doc", "read", "--path", "recognize.pdf")
        self.assertEqual(record["links"], ["https://example.invalid"])
        before = self.idx.read_bytes()
        worker.write_text("#!/bin/sh\nexit 1\n")
        subprocess.check_output([*run, "--retry-failed"], env=env, timeout=30)
        self.assertEqual(before, self.idx.read_bytes())

    @unittest.skipUnless(WORKER.is_file(), "Installed macOS layout")
    def test_private_install_and_separate_roots(self):
        self.build("--pdf-pages", "512", "--ocr-pages", "512", "--ocr-mode", "accurate")
        target = self.home / "private installation"
        env = {"HOME": str(self.home), "PATH": os.defpath}
        subprocess.run(
            [
                sys.executable,
                REPO / "scripts/install.py",
                "install",
                "--home",
                target,
                *self.flags,
            ],
            env=env,
            check=True,
            timeout=30,
            capture_output=True,
        )

        watcher = target / "build/tao-watch"
        installed = watcher.stat().st_ino
        subprocess.run(
            [
                sys.executable,
                REPO / "scripts/install.py",
                "install",
                "--home",
                target,
                *self.flags,
            ],
            env=env,
            check=True,
            timeout=30,
            capture_output=True,
        )
        self.assertEqual(installed, watcher.stat().st_ino)

        def invoke(*args):
            return json.loads(
                subprocess.check_output(
                    [target / "tao", *args], env=env, cwd=self.home, timeout=15
                )
            )["data"]

        self.assertEqual(invoke("health")["stats"]["files_total"], 3)
        other = self.home / "B"
        other.mkdir()
        self.assertEqual(
            invoke("vault", "reindex", "--vault-root", other)["stats"]["files_total"], 0
        )
        self.assertEqual(invoke("health")["stats"]["files_total"], 3)
        self.assertEqual(len(list((target / ".local").glob("*.idx"))), 2)


if __name__ == "__main__":
    unittest.main()
