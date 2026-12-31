"""TOON examples cross-checked against the Rust CLI's toon-format 0.7 defaults."""

from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

BINARY = Path(__file__).resolve().parents[1] / "build" / "tao"


class TestToon(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.root = self.home / "fixture"
        self.root.mkdir()
        (self.root / "Start.md").write_text(
            '[[Z, example]]\n"two" 🔎', encoding="utf-8"
        )
        (self.root / "Z, example.md").write_text("# End", encoding="utf-8")
        self.call("vault", "reindex")

    def call(self, *args):
        return subprocess.run(
            [
                BINARY,
                "--vault-root",
                self.root,
                "--index",
                self.home / "fixture.idx",
                *args,
            ],
            cwd=self.home,
            capture_output=True,
            check=True,
            encoding="utf-8",
            timeout=10,
        ).stdout

    def test_global_format_flag_and_tabular_rows(self):
        expected = (
            "ok: true\ndata:\n"
            "  total: 2\n"
            "  items[2]{path}:\n"
            "    Start.md\n"
            '    "Z, example.md"\n'
        )
        self.assertEqual(self.call("--toon", "doc", "list"), expected)
        self.assertEqual(self.call("doc", "list", "--toon"), expected)
        # The opt-in renderer must leave default machine output unchanged.
        normal = json.loads(self.call("doc", "list"))
        self.assertEqual(normal["data"]["items"][-1]["path"], "Z, example.md")

    def test_path_array_and_empty_list(self):
        path = self.call(
            "--toon", "graph", "path", "--from", "Start.md", "--to", "Z, example.md"
        )
        self.assertIn('  path[2]: Start.md,"Z, example.md"\n', path)
        self.assertIn(
            "  items: []\n", self.call("--toon", "doc", "list", "--scope", "missing")
        )

    def test_quoted_multiline_content(self):
        output = self.call("--toon", "doc", "read", "--path", "Start.md")
        self.assertIn('  content: "[[Z, example]]\\n\\"two\\" 🔎"\n', output)
