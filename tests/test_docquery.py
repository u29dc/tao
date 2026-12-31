"""Typed document queries against a disposable snapshot."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

BINARY = Path(__file__).resolve().parents[1] / "build" / "tao"


class DocQueryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.root = self.home / "vault"
        (self.root / "notes").mkdir(parents=True)
        (self.root / "notes2").mkdir()
        for name, priority, done in (
            ("notes/Alpha", 10, False),
            ("notes/Beta", 2, False),
            ("notes/Charlie", 11, True),
            ("notes/Delta", 10, False),
            ("notes2/Alpha", 20, False),
        ):
            (self.root / f"{name}.md").write_text(
                f"---\npriority: {priority}\ndone: {str(done).lower()}\n"
                'refs: ["A and B","café"]\n---\n'
                + ("orchid" if priority < 11 and name != "notes/Delta" else "rose"),
                encoding="utf-8",
            )
        (self.root / "notes" / "Empty.md").write_text("No metadata")
        (self.root / "notes" / "Text.txt").write_text("orchid")
        self.cli("vault", "reindex")

    def cli(self, *args, reject=False):
        p = subprocess.run(
            [BINARY, "--vault-root", self.root, "--index", self.home / "cache", *args],
            capture_output=True,
            text=True,
            cwd=self.home,
            timeout=10,
            check=False,
        )
        self.assertEqual(p.returncode, 2 if reject else 0, (args, p.stdout, p.stderr))
        output = json.loads(p.stdout)
        self.assertEqual(output["ok"], not reject)
        return output.get("data")

    def query(self, *args, reject=False):
        return self.cli("query", "--from", "docs", *args, reject=reject)

    def test_numeric_sort_before_pagination_and_projection(self):
        data = self.query(
            "--where",
            "priority >= 2 and done == false",
            "--scope",
            "notes",
            "--sort",
            "priority:desc,title:asc",
            "--select",
            "title,path,title",
            "--offset",
            "1",
            "--limit",
            "1",
        )
        self.assertEqual(data["columns"], ["title", "path"])
        self.assertEqual(data["total"], 3)
        self.assertTrue(data["has_more"])
        self.assertEqual(data["rows"], [{"title": "Delta", "path": "notes/Delta.md"}])

    def test_case_insensitive_contains_and_boolean_groups(self):
        data = self.query(
            "--where",
            'path contains "NOTES/" and (title starts_with \'A\' or title ends_with "eta")',
            "--select",
            "path",
            "--sort",
            "title:desc",
        )
        self.assertEqual(
            data["rows"], [{"path": "notes/Beta.md"}, {"path": "notes/Alpha.md"}]
        )

    def test_search_filtered_full_set_then_project(self):
        data = self.query(
            "--query",
            "orchid",
            "--where",
            "not done == true and refs contains 'CAFÉ'",
            "--sort",
            "priority",
            "--select",
            "title,priority,done",
            "--limit",
            "1",
        )
        self.assertEqual(data["total"], 2)
        self.assertEqual(
            data["rows"], [{"title": "Beta", "priority": 2, "done": False}]
        )

    def test_nulls_first_even_when_descending(self):
        data = self.query(
            "--sort",
            "priority:desc:nulls_first",
            "--select",
            "title,priority",
            "--limit",
            "2",
        )
        self.assertEqual(
            data["rows"],
            [{"title": "Empty", "priority": None}, {"title": "Alpha", "priority": 20}],
        )

    def test_unsorted_window_keeps_total_and_case_sensitive_exact_scope(self):
        args = (
            "--scope",
            "notes",
            "--where",
            "priority >= 2",
            "--select",
            "title",
            "--limit",
            "1",
        )
        page = self.query(*args, "--offset", "2")
        self.assertEqual(page["total"], 4)
        self.assertTrue(page["has_more"])
        self.assertEqual(page["rows"], [{"title": "Charlie"}])
        beyond = self.query(*args, "--offset", "12")
        self.assertFalse(beyond["has_more"])
        self.assertEqual(beyond["rows"], [])

    def test_frontmatter_never_reads_a_replacement_symlink(self):
        external = self.home / "external.md"
        external.write_text("---\npriority: 654321\n---\n")
        note = self.root / "notes" / "Alpha.md"
        note.unlink()
        note.symlink_to(external)
        self.query("--scope", "notes/Alpha.md", "--select", "priority", reject=True)

    def test_invalid_forms_never_fall_back_to_unfiltered_listing(self):
        for flag, value in [
            ("--where", "title contains 'Alpha' OR"),
            ("--where", "name like '*'"),
            ("--where", "priority > '2'"),
            ("--sort", "priority:odd"),
            ("--sort", "priority:asc:desc"),
            ("--where", "path contains null"),
            ("--select", "path,unknown(x)"),
            ("--select", ""),
            ("--where", "   "),
        ]:
            with self.subTest(value=value):
                self.query(flag, value, reject=True)
        self.query("--query", "", "--select", "path", reject=True)
        self.cli("query", "--from", "files", "--where", "title == 'Alpha'", reject=True)
        self.cli("doc", "list", "--select", "path", reject=True)


if __name__ == "__main__":
    unittest.main()
