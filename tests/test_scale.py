"""Exercise the benchmark oracle and guardrails without touching a real vault."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import scale


class ScaleTests(unittest.TestCase):
    def setUp(self):
        local = scale.private_folder(scale.ROOT / ".local")
        self.sandbox = scale.private_folder(local / "scale-sandbox")

    def test_exact_oracle_detects_wrong_edges_even_with_identical_count(self):
        paths = scale.names(256)
        ring = len(paths) - 2
        pairs = {
            (src, paths[j])
            for i, src in enumerate(paths)
            for j in scale.targets(i, ring, False)
        }
        self.assertEqual(len(pairs), 6 * ring + 2)
        pairs.remove((paths[0], paths[7]))
        pairs.add((paths[0], paths[6]))
        with (
            patch.object(scale.parity, "blood", return_value=(set(paths), pairs)),
            self.assertRaisesRegex(ValueError, "Missing synthetic edge"),
        ):
            scale.verify(None, None, paths, False, None)

    def test_reachability_changes_after_the_edit(self):
        ring = 11998
        self.assertIsNone(scale.distance(scale.FIRST_EDIT, ring, ring, False))
        self.assertEqual(scale.distance(scale.FIRST_EDIT, ring, ring, True), 1)
        self.assertEqual(scale.distance(ring, 0, ring, True), 1)
        self.assertEqual(scale.distance(0, 258, ring, False), 2)

    def test_range_and_symlink_guards(self):
        for size in [0, 255, 100001]:
            with self.assertRaisesRegex(ValueError, "Choose"):
                scale.run(size)
        with tempfile.TemporaryDirectory(dir=self.sandbox) as tmp:
            root = Path(tmp)
            alt = root / "elsewhere"
            alt.mkdir(mode=0o700)
            shortcut = root / "shortcut"
            shortcut.symlink_to(alt)
            with self.assertRaisesRegex(ValueError, "private directory"):
                scale.private_folder(shortcut)
            self.assertFalse(list(alt.iterdir()))

    def test_release_uses_disposable_vault(self):
        with (
            tempfile.TemporaryDirectory(dir=self.sandbox) as tmp,
            patch.object(scale, "ROOT", Path(tmp)),
        ):
            result = scale.run(256)
            self.assertEqual(result["cold"]["verified_edges"], 1526)
            self.assertEqual(result["noop"]["verified_edges"], 1526)
            self.assertEqual(result["one_note_edit"]["verified_edges"], 1522)
            self.assertFalse(list((Path(tmp) / ".local/scale-sandbox").iterdir()))
