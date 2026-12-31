"""Search alternative semantics, ranked windows and exact scope boundaries."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

BINARY = Path(__file__).resolve().parents[1] / "build" / "tao"


class AlternativesTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.root = self.home / "vault"
        (self.root / "notes").mkdir(parents=True)
        for name, text in {
            "Apple.md": "berry pie",
            "B.md": "berry",
            "C.md": "apple or berry pie",
            "D.md": "apple berry",
            "E.md": "pie",
            "F.md": "or\n東京 café",
            "Apple.txt": "",
        }.items():
            (self.root / "notes" / name).write_text(text, encoding="utf-8")
        (self.root / "notes2").mkdir()
        (self.root / "notes2" / "Apple.md").write_text("berry pie", encoding="utf-8")
        self.cli("vault", "reindex")

    def cli(self, *args, reject=False):
        process = subprocess.run(
            [BINARY, "--vault-root", self.root, "--index", self.home / "cache", *args],
            text=True,
            capture_output=True,
            timeout=10,
            cwd=self.home,
            check=False,
        )
        self.assertEqual(
            process.returncode,
            2 if reject else 0,
            (args, process.stdout, process.stderr),
        )
        reply = json.loads(process.stdout)
        self.assertEqual(reply["ok"], not reject)
        return reply.get("data")

    def paths(self, query, *options):
        result = self.cli("search", query, "--scope", "notes", "--ext", "md", *options)
        return [entry["path"] for entry in result["items"]]

    def test_alternatives_only_outside_quotes(self):
        for term in [
            "apple or berry",
            "apple Or berry",
            '"apple OR berry"',
            "'apple OR berry'",
            "apple-OR-berry",
        ]:
            self.assertEqual(self.paths(term), ["notes/C.md"])
        self.assertEqual(
            self.paths('"apple OR berry" OR 東京'), ["notes/C.md", "notes/F.md"]
        )
        self.assertEqual(self.paths("missing OR ca*"), ["notes/F.md"])
        self.assertEqual(
            self.paths("apple missing OR berry pie"), ["notes/Apple.md", "notes/C.md"]
        )
        self.assertEqual(self.paths("apple missing OR missing"), [])

    def test_rank_unique_before_window(self):
        expected = ["notes/Apple.md", "notes/C.md", "notes/D.md"]
        for term in [
            "apple OR berry pie",
            "berry pie\tOR\napple",
            'berry pie OR "apple" OR berry pie',
        ]:
            self.assertEqual(self.paths(term), expected)
            self.assertEqual(
                self.paths(term, "--limit", "1", "--offset", "1"), expected[1:2]
            )
            got = self.cli(
                "query",
                "--from",
                "docs",
                "--scope",
                "notes",
                "--query",
                term,
                "--select",
                "path",
            )
            self.assertEqual(got["total"], len(expected))
            self.assertEqual([x["path"] for x in got["rows"]], expected)
        data = self.cli("search", "--query", "unseen OR 東京", "--snippets")
        self.assertEqual(data["items"][0]["line"], 2)

    def test_large_window_identical_to_paginated(self):
        for i in range(128):
            text = ["alpha", "omega", "alpha omega", "other"][i % 4]
            (self.root / "notes" / f"{i:03}.md").write_text(text, encoding="utf-8")
        self.cli("vault", "reindex")
        query = "omega OR alpha"
        expected = [f"notes/{i:03}.md" for i in range(128) if i % 4 != 3]
        self.assertEqual(self.paths(query, "--limit", "1000"), expected)
        for offset in range(0, 120, 24):
            page = self.cli("search", query, "--limit", "24", "--offset", str(offset))
            self.assertEqual(
                [item["path"] for item in page["items"]], expected[offset : offset + 24]
            )
            self.assertEqual(page["truncated"], offset + 24 < len(expected))

    def test_invalid_or_unbounded_queries(self):
        for term in (
            "OR apple",
            "apple OR",
            "berry OR OR apple",
            " OR ".join(["apple"] * 65),
        ):
            self.cli("search", term, reject=True)
        self.assertEqual(self.paths(" OR ".join(["東京"] * 64)), ["notes/F.md"])
