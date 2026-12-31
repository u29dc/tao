"""Isolate indexing from OCR and compare Rust size and speed optimizations."""

import argparse
import json
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

from control import BLOOD
from scale_check import HERE, scale, timed


def run(root, folder, rounds):
    blood = BLOOD / "build/tao"
    engines = {
        "blood": (blood, ["--pdf-pages", "0", "--ocr-pages", "0"]),
        "rust": (HERE / "target/release/tao", ["--ocr-mode", "off"]),
        "rust_speed": (HERE / "target/speed/tao", ["--ocr-mode", "off"]),
    }
    samples = {name: [] for name in engines}
    for i in range(rounds):
        names = list(engines)
        for name in names[i % len(names) :] + names[: i % len(names)]:
            binary, flags = engines[name]
            path = folder / f"{i}-{name}.idx"
            samples[name].append(
                timed(
                    [
                        binary,
                        "--vault-root",
                        root,
                        "--index",
                        path,
                        "vault",
                        "reindex",
                        "--force",
                        *flags,
                    ],
                    folder,
                )
            )
    summary = {}
    for name, (binary, _) in engines.items():
        path = folder / f"{rounds - 1}-{name}.idx"
        result = (
            subprocess.run(
                [
                    sys.executable,
                    "-B",
                    HERE / "scripts/parity_check.py",
                    "--vault-root",
                    root,
                    "--baseline",
                    folder / f"{rounds - 1}-blood.idx",
                    "--index",
                    path,
                    "--binary",
                    binary,
                    "--terms",
                ],
                capture_output=True,
                check=True,
            )
            if name != "blood"
            else None
        )
        if result:
            data = json.loads(result.stdout)
            scale.check(data["exact_match"], "Index disagrees")
        summary[name] = {
            "bytes": binary.stat().st_size,
            "index_bytes": path.stat().st_size,
            "median_ms": statistics.median(row["ms"] for row in samples[name]),
            "median_mib": statistics.median(row["peak_mib"] for row in samples[name]),
            "samples": samples[name],
        }
    return summary


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--vault-root", type=Path, required=True)
    p.add_argument("--rounds", type=int, default=5)
    args = p.parse_args()
    with tempfile.TemporaryDirectory(dir=HERE / ".local") as stage:
        print(
            json.dumps(
                run(args.vault_root.resolve(), Path(stage), args.rounds), indent=2
            )
        )
