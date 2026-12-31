"""Exercise the release executable in disposable vaults, never the default vault."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

BINARY = Path(__file__).resolve().parents[1] / "build" / "tao"
NOTE = "notes/Start.md"
NEXT = "notes/Target.md"
END = "notes/End.md"
TABLE = """filters:
  and:
    - file.inFolder("notes")
    - status == "ready"
views:
  - type: table
    name: Ordered
    order:
      - file.name
      - priority
    sort:
      - property: priority
        direction: DESC
"""


class TestCLI(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name).resolve()
        self.root = self.home / "vault"
        self.root.mkdir()
        self.index = self.home / "index.bin"
        self.write(".taoignore", "hidden/\n**/*.tmp\n")
        self.write(
            NOTE, "[[Branch#Intro]]\n[[Target#Missing]]\n[[Target#^p]]\n[[Unknown]]\n"
        )
        self.write(
            NEXT,
            "---\naliases: [Branch]\ntags: [study]\nstatus: ready\npriority: 2\n---\n# Intro\nOrchid ^p\n- [ ] Check plan\n- [x] Sent\n[[End]]\n",
        )
        self.write(END, "---\nstatus: ready\npriority: 10\n---\n# Final")
        self.write("notes2/neighbour.md", "Orchid")
        self.write("unicode.txt", "a🍎bétá")
        self.write("table.base", TABLE)
        self.write(
            "board.canvas",
            json.dumps(
                {
                    "nodes": [
                        {"id": "a", "type": "file", "file": NEXT, "subpath": "#Intro"},
                        {"id": "b", "type": "text", "text": "🌻\n[[End]]"},
                    ],
                    "edges": [],
                }
            ),
        )
        self.write("hidden/private.md", "private")
        self.write("notes/cache.tmp", "excluded")
        self.write(".git/hidden.md", "excluded")
        self.secret = self.home / "secret.md"
        self.secret.write_text("external-note", encoding="utf-8")
        (self.root / "shortcut.md").symlink_to(self.secret)
        self.ok("vault", "reindex")

    def write(self, relative, contents):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents, encoding="utf-8")

    def invoke(self, *args, root=None, index=None, stdin=""):
        env = os.environ.copy()
        env.pop("TAO_VAULT_ROOT", None)
        env.pop("TAO_BLOOD_INDEX", None)
        return subprocess.run(
            [
                BINARY,
                "--vault-root",
                root or self.root,
                "--index",
                index or self.index,
                *args,
            ],
            input=stdin,
            capture_output=True,
            encoding="utf-8",
            timeout=10,
            cwd=self.home,
            env=env,
            check=False,
        )

    def ok(self, *args):
        proc = self.invoke(*args)
        self.assertEqual(proc.returncode, 0, (args, proc.stdout, proc.stderr))
        reply = json.loads(proc.stdout)
        self.assertTrue(reply["ok"], reply)
        return reply["data"]

    def reject(self, *args, **kwargs):
        proc = self.invoke(*args, **kwargs)
        self.assertEqual(proc.returncode, 2, (args, proc.stdout, proc.stderr))
        self.assertFalse(json.loads(proc.stdout)["ok"])
        self.assertNotIn("external-note", proc.stdout)

    def test_context_and_oriented_hop_evidence(self):
        hits = self.ok(
            "search", "Orchid", "--scope", "notes", "--context", "--snippets"
        )["items"]
        self.assertEqual(len(hits), 1)
        self.assertIn("Orchid", hits[0]["snippet"])
        self.assertEqual(hits[0]["line"], 8)
        self.assertIn(END, hits[0]["context"])
        for start, end in ((NOTE, END), (END, NOTE)):
            result = self.ok(
                "graph", "path", "--from", start, "--to", end, "--evidence"
            )
            self.assertEqual(result["path"], [start, NEXT, end])
            self.assertCountEqual([r["path"] for r in result["evidence"]], [NOTE, NEXT])
            self.assertCountEqual(
                [r["destination"] for r in result["evidence"]], [NEXT, END]
            )
        self.assertEqual(
            self.ok(
                "graph",
                "path",
                "--from",
                END,
                "--to",
                NOTE,
                "--direction",
                "outgoing",
                "--evidence",
            )["evidence"],
            [],
        )
        self.write(NEXT, "Changed after indexing")
        hit = self.ok("search", "Orchid", "--snippets", "--scope", "notes")["items"][0]
        self.assertFalse(hit["index_current"])
        self.assertNotIn("snippet", hit)

    def test_snapshot_binding_and_ignores(self):
        paths = {row["path"] for row in self.ok("files", "list")["items"]}
        self.assertEqual(
            paths,
            {
                NOTE,
                NEXT,
                END,
                "notes2/neighbour.md",
                "unicode.txt",
                "table.base",
                "board.canvas",
            },
        )
        self.assertEqual(self.index.stat().st_mode & 0o777, 0o600)
        self.assertTrue(self.ok("vault", "preflight")["current"])
        other = self.home / "other"
        other.mkdir()
        self.reject("health", root=other)
        inside = self.root / "notes/index.bin"
        self.reject("vault", "reindex", index=inside)
        self.assertFalse(inside.exists())
        self.write(".taoignore", "notes/\nhidden/\n**/*.tmp\n")
        self.reject("search", "Orchid")
        self.ok("vault", "reindex")
        self.assertFalse(self.ok("doc", "list", "--scope", "notes")["items"])

    def test_bad_snapshots_fail_closed(self):
        data = self.index.read_bytes()
        for corrupt in (b"", data[:80], data[:-1], b"INVALID!" + data[8:]):
            self.index.write_bytes(corrupt)
            self.reject("health")
        self.index.unlink()
        self.index.symlink_to(self.secret)
        self.reject("vault", "reindex")
        self.assertEqual(self.secret.read_text(encoding="utf-8"), "external-note")

    def test_link_replacement_and_traversal(self):
        self.reject("doc", "read", "--path", "../secret.md")
        self.reject("doc", "read", "--path", "shortcut.md")
        (self.root / NEXT).unlink()
        (self.root / NEXT).symlink_to(self.secret)
        self.reject("doc", "read", "--path", NEXT)
        self.reject(
            "base", "view", "--path-or-id", "table.base", "--view-name", "Ordered"
        )

    def test_utf8_continuation_and_revision(self):
        args = ("doc", "read", "--path", "unicode.txt")
        head = self.ok(*args, "--max-bytes", "4")
        self.assertEqual(
            (head["content"], head["next_offset"], head["truncated"]), ("a", 1, True)
        )
        tail = self.ok(*args, "--offset", "1", "--revision", head["revision"])
        self.assertEqual(head["content"] + tail["content"], "a🍎bétá")
        self.reject(*args, "--offset", "2")
        self.write("unicode.txt", "replaced")
        self.reject(*args, "--offset", "1", "--revision", head["revision"])
        self.assertFalse(self.ok(*args)["index_current"])
        self.assertFalse(self.ok("vault", "preflight")["current"])
        self.ok("vault", "reindex")
        self.assertTrue(self.ok(*args)["index_current"])

    def test_graph_evidence_and_routes(self):
        items = self.ok("graph", "evidence", "--path", NOTE)["items"]
        self.assertEqual(
            [row["status"] for row in items],
            ["resolved", "bad_anchor", "resolved", "unresolved"],
        )
        self.assertEqual(
            (items[0]["target"], items[0]["destination"], items[0]["line"]),
            ("Branch", NEXT, 1),
        )
        self.assertEqual(self.ok("graph", "audit", "--kind", "bad_anchor")["total"], 1)
        self.assertEqual(
            self.ok("graph", "links", "--path", NOTE, "--direction", "outgoing")[
                "items"
            ],
            [{"path": NEXT}],
        )
        route = self.ok(
            "graph", "path", "--from", NOTE, "--to", END, "--direction", "outgoing"
        )
        self.assertEqual(route["path"], [NOTE, NEXT, END])
        walk = self.ok(
            "graph", "walk", "--path", NOTE, "--direction", "outgoing", "--depth", "2"
        )
        self.assertEqual(
            [(r["path"], r["depth"]) for r in walk["items"]],
            [(NOTE, 0), (NEXT, 1), (END, 2)],
        )
        related = self.ok("graph", "related", "--path", NOTE)["items"]
        self.assertIn((END, NEXT), [(r["path"], r["via"]) for r in related])

    def test_canvas_offsets(self):
        links = self.ok("graph", "evidence", "--path", "board.canvas")["items"]
        self.assertEqual([row["destination"] for row in links], [NEXT, END])
        source = (self.root / "board.canvas").read_bytes()
        self.assertEqual(links[1]["byte"], source.index(b"[[End]]"))

    def test_scope_and_filters(self):
        data = self.ok(
            "search", "orchid", "--scope", "notes", "--ext", "md", "--context"
        )
        self.assertEqual([r["path"] for r in data["items"]], [NEXT])
        self.assertEqual(set(data["items"][0]["context"]), {NOTE, END})
        self.reject("search", "orchid", "--scope", "notes", "--scope", "notes2")
        self.reject("search", "orchid", "--path", NOTE)
        self.assertFalse(
            self.ok("search", "--path", NEXT, "--scope", "notes2")["items"]
        )

    def test_base_date_and_query_forms(self):
        self.write(
            "computed.base",
            """filters:
  and:
    - file.inFolder("notes")
formulas:
  next: today() + '1d'
views:
  - type: table
    name: Calendar
    order:
      - file.name
      - formula.next
""",
        )
        self.ok("vault", "reindex")
        self.assertTrue(
            self.ok("base", "schema", "--path-or-id", "computed.base")["views"][0][
                "requires_as_of"
            ]
        )
        self.reject("base", "view", "--path-or-id", "computed.base")
        direct = self.ok(
            "base", "view", "--path-or-id", "computed.base", "--as-of", "2024-02-28"
        )
        self.assertEqual(
            direct,
            self.ok("query", "--from", "base:computed.base", "--as-of", "2024-02-28"),
        )
        self.assertIn("2024-02-29", json.dumps(direct))
        self.assertEqual(
            self.ok("query", "--from", "meta:tags"), self.ok("meta", "tags")
        )
        self.assertEqual(self.ok("query", "--from", "task"), self.ok("task", "list"))
        self.reject("query", "--from", "base:computed.base", "--query", "unsafe")

    def test_tasks_and_metadata(self):
        task = self.ok("task", "list", "--state", "open", "--query", "plan")
        self.assertEqual(
            task["items"],
            [{"path": NEXT, "line": 9, "text": "Check plan", "state": "open"}],
        )
        self.assertEqual(
            self.ok("query", "--from", "tasks", "--state", "done")["total"], 1
        )
        for kind, token in (("aliases", "Branch"), ("tags", "study")):
            self.assertEqual(
                self.ok("meta", kind)["items"], [{"token": token, "total": 1}]
            )
        self.assertIn(
            {"key": "status", "total": 2}, self.ok("meta", "properties")["items"]
        )

    def test_base_and_structural_validation(self):
        args = ("--path-or-id", "table.base")
        self.assertTrue(self.ok("base", "schema", *args)["views"][0]["executable"])
        data = self.ok("base", "view", *args, "--view-name", "Ordered", "--limit", "1")
        self.assertEqual((data["total"], data["has_more"]), (2, True))
        self.assertEqual(
            data["rows"][0]["values"], {"file.name": "End", "priority": 10}
        )
        self.reject("base", "view", *args, "--view-name", "absent")
        self.assertEqual(self.ok("validate", "notes", "--recursive")["invalid"], 0)
        self.write(NOTE, "---\nfoo: [broken\n---\n")
        self.write("table.base", "views:\n  - type: timeline\n    name: Broken\n")
        self.ok("vault", "reindex")
        invalid = self.ok("validate", ".", "--recursive")
        self.assertEqual(
            {r["path"] for r in invalid["diagnostics"]}, {NOTE, "table.base"}
        )
        self.reject("base", "view", *args)

    def test_jsonl_recovers_without_mutations(self):
        index_before = self.index.read_bytes()
        note_before = (self.root / NOTE).read_bytes()
        commands = [
            ["health"],
            None,
            ["doc", "write", "--path", NOTE],
            ["vault", "reindex"],
            ["health", "--index", str(self.home / "elsewhere")],
            ["task", "list", "--state", "open"],
        ]
        lines = "\n".join(
            "not-json" if cmd is None else json.dumps(cmd) for cmd in commands
        )
        proc = self.invoke("serve", stdin=lines)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        results = [json.loads(line) for line in proc.stdout.splitlines()]
        self.assertEqual(
            [r["ok"] for r in results], [True, False, False, False, False, True]
        )
        self.assertEqual(results[-1]["data"]["total"], 1)
        self.assertEqual(self.index.read_bytes(), index_before)
        self.assertEqual((self.root / NOTE).read_bytes(), note_before)


if __name__ == "__main__":
    unittest.main()
