"""Check ranked discovery and source evidence in a disposable vault."""

import json
import math
import subprocess
import tempfile
import unittest
from collections import defaultdict
from pathlib import Path

BINARY = Path(__file__).resolve().parents[1] / "build" / "tao"
CASE = "notes/Case.md"
FILE = "notes/Document.txt"
SEED = "Seed.md"
HUB = "Index.md"
FOCUS = "Topic.md"
OTHER = "Other.md"
ISLAND = "Island.md"


def oracle(edges, seeds, depth):
    """Propagate dense probabilities independently of the local CSR expansion."""
    graph = {name: set() for name in edges}
    for source, links in edges.items():
        for target in links:
            if target != source:
                graph[source].add(target)
                graph[target].add(source)
    prior = {u: math.sqrt(8 / max(8, len(ns))) for u, ns in graph.items()}
    mass = {u: 1 / len(seeds) for u in seeds}
    scores = defaultdict(float)
    for _ in range(depth):
        outgoing = defaultdict(float)
        for u, p in mass.items():
            weights = {v: prior[u if len(graph[v]) == 1 else v] for v in graph[u]}
            norm = sum(weights.values())
            for v, w in weights.items():
                outgoing[v] += p * 0.75 * w / norm
        for v, p in outgoing.items():
            if v not in seeds:
                scores[v] += p * 0.25 * prior[v]
        mass = outgoing
    return scores


class NeighborhoodTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name).resolve()
        self.vault = home / "vault"
        self.command = [BINARY, "--vault-root", self.vault, "--index", home / "store"]
        leaves = [f"attachments/F{i:02}.txt" for i in range(32)]
        self.links = {
            SEED: [HUB, FOCUS, FOCUS, SEED],
            FOCUS: [SEED],
            HUB: [CASE, *leaves],
            CASE: [FOCUS, FILE],
            FILE: [],
            OTHER: [CASE, "notes2/OtherCase.md"],
            "notes2/OtherCase.md": [],
            ISLAND: [],
            **{leaf: [] for leaf in leaves},
        }
        for name, links in self.links.items():
            file = self.vault / name
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("".join(f"[[{dst}]]\n" for dst in links), encoding="utf-8")
        self.cli("vault", "reindex")

    def cli(self, *args, reject=False):
        proc = subprocess.run(
            [*self.command, *args],
            text=True,
            check=False,
            capture_output=True,
            cwd=self.vault.parent,
            timeout=10,
        )
        self.assertEqual(
            proc.returncode, 2 if reject else 0, (args, proc.stdout, proc.stderr)
        )
        packet = json.loads(proc.stdout)
        self.assertEqual(packet["ok"], not reject)
        return packet.get("data")

    def discover(self, *args, **kwargs):
        return self.cli("graph", "neighborhood", *args, **kwargs)

    def test_scores_match_oracle_for_both_modes(self):
        for seeds, args in [
            ([SEED], ["--path", SEED]),
            ([SEED, OTHER], ["--from", SEED, "--to", OTHER]),
        ]:
            for depth in [1, 2, 3, 8]:
                with self.subTest(seeds=seeds, depth=depth):
                    expected = oracle(self.links, seeds, depth)
                    data = self.discover(*args, "--depth", str(depth), "--limit", "100")
                    self.assertEqual(data["total"], len(expected))
                    self.assertCountEqual(
                        [r["path"] for r in data["items"]], expected.keys()
                    )
                    last_score = math.inf
                    for row in data["items"]:
                        self.assertAlmostEqual(
                            row["score"], expected[row["path"]], places=12
                        )
                        self.assertLessEqual(row["score"], last_score)
                        last_score = row["score"]
                        route = row["route"]
                        self.assertIn(route[0], seeds)
                        self.assertEqual(route[-1], row["path"])
                        self.assertEqual(len(route) - 1, row["hops"])
                        self.assertLessEqual(row["hops"], depth)
                        self.assertEqual(len(route), len(set(route)))
                        self.assertNotIn("evidence", row)

    def test_scope_and_oriented_evidence_through_other_folders(self):
        data = self.discover(
            "--path", SEED, "--depth", "4", "--scope", "notes", "--evidence"
        )
        self.assertEqual(data["total"], 2)
        items = {r["path"]: r for r in data["items"]}
        self.assertEqual(set(items), {CASE, FILE})
        self.assertEqual(items[FILE]["route"], [SEED, FOCUS, CASE, FILE])
        self.assertEqual(
            [(r["path"], r["destination"]) for r in items[FILE]["evidence"]],
            [(SEED, FOCUS), (CASE, FOCUS), (CASE, FILE)],
        )
        self.assertEqual(
            self.discover("--path", SEED, "--depth", "4", "--scope", CASE)["total"], 1
        )

    def test_stable_seed_order_and_pagination(self):
        args = ["--from", SEED, "--to", OTHER]
        page = self.discover(*args)
        self.assertEqual(page, self.discover("--from", OTHER, "--to", SEED))
        for start, limit in [(0, 0), (0, 3), (2, 6), (99, 5)]:
            got = self.discover(*args, "--offset", str(start), "--limit", str(limit))
            self.assertEqual(got["total"], page["total"])
            self.assertEqual(got["items"], page["items"][start : start + limit])
        self.assertEqual(self.discover("--path", ISLAND)["total"], 0)

    def test_invalid_seeds_and_options_are_not_widened(self):
        for args in [
            [],
            ["--path", "Missing.md"],
            ["--from", SEED],
            ["--to", SEED],
            ["--path", SEED, "--from", FOCUS, "--to", OTHER],
            ["--path", SEED, "--depth", "0"],
            ["--path", SEED, "--depth", "9"],
            ["--path", SEED, "--direction", "outgoing"],
        ]:
            with self.subTest(args=args):
                self.discover(*args, reject=True)
