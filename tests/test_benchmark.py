"""No live-vault reads. These fixtures cover timing and privacy guarantees."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import benchmark as bench


class BenchmarkTests(unittest.TestCase):
    def test_cli_positions(self):
        rust = bench.Engine("rust", Path("r"), Path("v"))
        blood = bench.Engine("blood", Path("b"), Path("v"), Path("i"))
        self.assertEqual(rust.argv(["health"]), ["r", "health", "--vault-root", "v"])
        self.assertEqual(
            blood.argv(["health"]), ["b", "--vault-root", "v", "--index", "i", "health"]
        )

    def test_cache_labels_whitelisted(self):
        from collections import Counter

        states = Counter()
        for cache in ("hit", "bypass", "PRIVATE"):
            bench.decode(
                json.dumps(
                    {
                        "ok": True,
                        "data": {},
                        "meta": {
                            "runtime": {"backend": "daemon", "resultCache": cache}
                        },
                    }
                ),
                "rust",
                states,
            )
        self.assertEqual(
            dict(states), {"daemon_hit": 1, "daemon_bypass": 1, "daemon_unknown": 1}
        )

    def test_nearest_rank_and_median(self):
        self.assertEqual(
            bench.summary(range(20, 0, -1)), {"median_ms": 10.5, "p95_ms": 19}
        )

    def test_walk_projection_and_direction(self):
        command = ["graph", "walk", "--path", "a.md"]
        rust = {
            "items": [
                {"source_path": "a.md", "target_path": "b.md"},
                {"source_path": "c.md", "target_path": "a.md"},
            ]
        }
        blood = {"items": [{"path": name} for name in ["a.md", "b.md", "c.md"]]}
        a = bench.projection("walk", "rust", command, rust)
        b = bench.projection("walk", "blood", command, blood)
        self.assertEqual(a, {"b.md", "c.md"})
        self.assertEqual(a, b)

    def test_incomplete_and_wrong_results_fail(self):
        with self.assertRaises(bench.Failed):
            bench.projection("orphans", "rust", [], {"total": 1, "items": []})
        with self.assertRaises(bench.Failed):
            bench.projection("read", "rust", [], {"segments": []})
        with self.assertRaises(bench.Failed):
            bench.projection("search", "blood", [], {"items": []})
        with self.assertRaises(bench.Failed):
            bench.projection(
                "path",
                "blood",
                ["graph", "path", "--from", "a", "--to", "b"],
                {"path": ["a", "c"]},
            )
        with self.assertRaises(bench.Failed):
            bench.projection(
                "health",
                "blood",
                [],
                {"stats": {"files_total": 1, "markdown_files": 2}},
            )

    def test_pdf_quality_and_cache_labels(self):
        rust = {
            "stale": False,
            "coverage": "complete",
            "total_segments": 1,
            "segments": [{"method": "native", "text": "private text"}],
        }
        blood = {
            "index_current": True,
            "truncated": False,
            "cached": False,
            "page": 1,
            "content": "private  text\n",
        }
        a = bench.projection("pdf", "rust", [], rust)
        b = bench.projection("pdf", "blood", [], blood)
        result = bench.compare("pdf", a, b)
        self.assertTrue(result["same_words"])
        self.assertFalse(result["same_text"])
        self.assertFalse(result["blood_indexed_text"])
        self.assertNotIn("private", json.dumps(result))
        with self.assertRaises(bench.Failed):
            bench.projection("pdf", "rust", [], {**rust, "total_segments": 2})
        with self.assertRaises(bench.Failed):
            bench.projection("pdf", "blood", [], {**blood, "index_current": False})

    def test_private_content_does_not_escape(self):
        secret = "PRIVATE-DOCUMENT"
        for raw in (
            b"not JSON",
            json.dumps({"ok": False, "reason": secret}),
            json.dumps({"ok": True, "data": secret}),
        ):
            with self.assertRaises(bench.Failed) as exc:
                bench.decode(raw, "benchmark")
            self.assertNotIn(secret, str(exc.exception))
        for a, b in ((secret, secret + "x"), (secret, secret)):
            result = bench.compare("read", a, b)
            self.assertTrue(result["common_window_matches"])
            self.assertEqual(result["same_text"], a == b)
            self.assertNotIn(secret, json.dumps(result))

    def test_persistent_protocol_with_long_unicode_lines(self):
        echo = Mock()
        echo.argv.return_value = [
            sys.executable,
            "-u",
            "-c",
            "import sys,json\nfor line in sys.stdin:\n print(json.dumps({'ok': True, 'data': {'args':json.loads(line)}}))",
        ]
        with bench.serve(echo) as server:
            for cmd in (["search", "日" * 20000], ["doc", "read", "--path", 'a b".md']):
                self.assertEqual(bench.exchange(server, cmd)[2]["args"], cmd)

    def test_warmups_excluded_and_matched_projections_checked(self):
        engines = [
            bench.Engine(name, Path(sys.executable), Path("secret"))
            for name in ("rust", "blood")
        ]
        cases = {"search": ["search", "secret"]}
        calls = []

        def fake(argv, label, *, envelope=True, states=None):
            if not envelope:
                return 1.0
            calls.append(label)
            return (
                (1000 if len(calls) <= 2 else 5),
                100,
                {"candidates": [{"path": "secret"}], "items": [{"path": "secret"}]},
            )

        with (
            patch.object(bench, "invoke", side_effect=fake),
            patch.object(bench, "exchange") as exchange,
        ):
            exchange.return_value = 1, 100, {"items": [{"path": "secret"}]}
            report = bench.run(engines, cases, 3, 1, 42, server=True)
            self.assertNotIn("secret", json.dumps(report))
            self.assertEqual(report["cases"]["search"]["rust"]["p95_ms"], 5)
            self.assertEqual(
                report["cases"]["search"][
                    "paired_median_time_ratio_rust_cli_over_blood_serve"
                ],
                5,
            )
            self.assertEqual(len(calls), 8)
            exchange.return_value = 1, 100, {"items": [{"path": "mismatch"}]}
            with self.assertRaises(bench.Failed):
                bench.run(engines, cases, 1, 1, 42, server=True)


if __name__ == "__main__":
    unittest.main()
