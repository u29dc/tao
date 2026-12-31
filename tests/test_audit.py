"""Audit a disposable graph without reading or changing a real vault."""

import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from test_pdf import REMOTE, native

BINARY = Path(__file__).resolve().parents[1] / "build" / "tao"


class GraphAudit(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home = Path(temp.name).resolve()
        self.root = home / "vault"
        self.root.mkdir()
        self.index = home / "snapshot"

    def cli(self, *args, reject=False):
        result = subprocess.run(
            [BINARY, "--vault-root", self.root, "--index", self.index, *args],
            cwd=self.root.parent,
            capture_output=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(
            result.returncode, 2 if reject else 0, (args, result.stdout, result.stderr)
        )
        packet = json.loads(result.stdout)
        self.assertEqual(packet["ok"], not reject)
        return packet.get("data")

    def audit(self, kind, *args, **kwargs):
        return self.cli("graph", "audit", "--kind", kind, *args, **kwargs)

    def build(self, files, pages=0):
        for name, body in files.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body if isinstance(body, bytes) else body.encode())
        self.cli("vault", "reindex", "--pdf-pages", str(pages))

    def topology(self):
        self.build(
            {
                "Root.md": "[[end/Sink]]\n![[asset.png]]",
                "asset.png": "",
                "end/Sink.md": "# End\n[[#End]]",
                "back/A.md": "[[back/B]]",
                "back/B.md": "[[back/A]]\n[[Root]]",
                "island/A.md": "[[island/B]]",
                "island/B.md": "[[island/A]]",
                "island2/self.md": "# Loop\n[[#Loop]]",
                "Loose.txt": "",
            }
        )

    def test_topology_and_hidden_cycle(self):
        self.topology()
        previous = self.index.read_bytes()
        report = self.audit("health", "--from", "Root.md", "--limit", "20")
        self.assertEqual((report["notes"], report["attachments"]), (7, 2))
        self.assertEqual(report["largest_component"], 5)
        self.assertEqual(report["components"]["total"], 4)
        expected = {
            "floating": {"Loose.txt", "island2/self.md"},
            "no_incoming": {"Loose.txt", "island2/self.md"},
            "deadends": {"asset.png", "end/Sink.md"},
            "disconnected": {
                "island/A.md",
                "island/B.md",
                "Loose.txt",
                "island2/self.md",
            },
        }
        expected["unreachable"] = expected["disconnected"] | {"back/A.md", "back/B.md"}
        for kind, paths in expected.items():
            with self.subTest(kind=kind):
                extra = ["--from", "Root.md"] if kind == "unreachable" else []
                page = self.audit(kind, "--only", "all", *extra)
                self.assertEqual(page, report[kind])
                self.assertEqual(page["total"], len(paths))
                self.assertEqual({row["path"] for row in page["items"]}, paths)
        self.assertEqual(self.audit("deadends")["items"], [{"path": "end/Sink.md"}])
        self.assertEqual(self.audit("inbound-scope"), self.audit("no_incoming"))
        self.assertEqual(self.audit("orphans")["total"], 1)
        self.assertEqual(self.index.read_bytes(), previous)

    def test_filter_after_global_traversal(self):
        self.topology()
        self.assertNotIn("unreachable", self.audit("health"))
        report = self.audit("health", "--scope", "end", "--from", "back/A.md")
        self.assertEqual(report["unreachable"]["total"], 0)
        self.assertEqual(report["no_incoming"]["total"], 0)
        self.assertEqual(report["deadends"]["total"], 1)
        self.assertEqual(
            report["components"]["items"],
            [{"sample": ["end/Sink.md"], "matched": 1, "size": 5, "main": True}],
        )
        self.assertEqual(self.audit("health", "--scope", "island")["files"], 2)
        self.assertEqual(self.audit("components", "--scope", "island")["total"], 1)
        attachments = self.audit("health", "--only", "attachments")
        self.assertEqual((attachments["files"], attachments["notes"]), (2, 0))
        self.assertEqual(attachments["deadends"]["items"], [{"path": "asset.png"}])
        notes = self.audit("health", "--only", "notes")
        self.assertEqual(notes["floating"], self.audit("orphans"))
        self.assertEqual(notes["deadends"], self.audit("deadends"))
        self.assertEqual(notes["no_incoming"], self.audit("inbound-scope"))

    def test_issues_count_occurrences_and_keep_the_source(self):
        self.build(
            {
                "Root.md": "[[Folder/Target#gone]]\n[[Missing]]\n[[Missing]]\n[[Twin]]",
                "Folder/Target.md": "# Present",
                "X/Twin.md": "",
                "Y/Twin.md": "",
                "bad.md": b"\xff",
            }
        )
        report = self.audit("health")
        for kind, count in [
            ("missing", 2),
            ("bad_anchor", 1),
            ("ambiguous", 1),
            ("unreadable", 1),
        ]:
            self.assertEqual(report[kind]["total"], count)
            self.assertEqual(report[kind], self.audit(kind))
        self.assertEqual(self.audit("unresolved")["total"], 4)
        self.assertEqual(self.audit("broken-anchors"), report["bad_anchor"])
        self.assertEqual(report["bad_anchor"]["items"][0]["fragment"], "gone")
        self.assertEqual([r["line"] for r in report["missing"]["items"]], [2, 3])
        self.assertEqual(self.audit("missing", "--only", "attachments")["total"], 0)
        self.assertEqual(self.audit("issues", "--scope", "Root.md")["total"], 4)

    @unittest.skipUnless(shutil.which("pdftotext"), "requires Poppler")
    def test_pdf_references_separate_from_missing_links(self):
        self.build({"papers/Doc.pdf": native(), "Root.md": "[[Missing]]"}, pages=2)
        report = self.audit("health")
        self.assertEqual(report["pdf_reference"]["items"][0]["target"], REMOTE)
        self.assertEqual(report["missing"]["total"], 1)
        self.assertEqual(self.audit("unresolved")["total"], 1)
        self.assertEqual(
            self.audit("health", "--only", "notes")["pdf_reference"]["total"], 0
        )
        self.assertEqual(
            self.audit("health", "--only", "attachments")["missing"]["total"], 0
        )

    def test_paging_and_ties(self):
        self.build({f"{i}.md": "[[missing]]" for i in range(7)})
        first = self.audit("health")
        self.assertEqual(first["limit"], 3)
        self.assertEqual(first["components"]["items"][0]["sample"], ["0.md"])
        self.assertTrue(first["components"]["items"][0]["main"])
        all_pages = self.audit("health", "--limit", "50")
        for start, size in [(0, 0), (0, 3), (3, 4), (30, 5)]:
            report = self.audit("health", "--offset", str(start), "--limit", str(size))
            for key in (
                "floating",
                "no_incoming",
                "components",
                "disconnected",
                "missing",
            ):
                page = report[key]
                self.assertEqual(page["total"], all_pages[key]["total"])
                self.assertEqual(
                    page["items"], all_pages[key]["items"][start : start + size]
                )

    def test_empty_and_invalid(self):
        self.build({})
        report = self.audit("health")
        self.assertEqual(report["files"], 0)
        self.assertEqual(report["components"], {"items": [], "total": 0})
        self.assertEqual(report["largest_component"], 0)
        for args in [
            ("unreachable",),
            ("health", "--from", "missing.md"),
            ("health", "--from", ""),
            ("floating", "--from", "file.md"),
            ("health", "--only", ""),
            ("health", "--only", "not-a-type"),
            ("health", "--only", "notes", "--include-non-md"),
            ("bridges", "--only", "notes"),
        ]:
            with self.subTest(args=args):
                self.audit(*args, reject=True)
