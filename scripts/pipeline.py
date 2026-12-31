#!/usr/bin/env python3
"""Compare one Blood process with repeated Rust invocations for a graph workload.

Samples without replacement from all Markdown files with a fixed seed. Times
include launch, response collection, decoding and set construction. The CLI
shapes differ. Compare unique adjacent paths, retaining counts of differences.
"""

import argparse
import json
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path

import parity
from benchmark import ROOT, Engine, Failed, invoke


def neighbours(result):
    return frozenset(item["path"] for item in result["items"] if item.get("path"))


def rust_cli(engine, commands):
    return [neighbours(invoke(engine.argv(argv), "rust links")[2]) for argv in commands]


def blood_pipe(engine, commands):
    payload = b"".join((json.dumps(argv) + "\n").encode() for argv in commands)
    run = subprocess.run(
        engine.argv(["serve"]),
        input=payload,
        capture_output=True,
        timeout=60,
        check=False,
    )
    replies = [json.loads(line) for line in run.stdout.splitlines()]
    if (
        run.returncode
        or len(replies) != len(commands)
        or not all(x["ok"] for x in replies)
    ):
        raise Failed("Blood did not return a successful response per command")
    return [neighbours(x["data"]) for x in replies]


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-vault", type=Path, required=True)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--blood", type=Path, default=ROOT / "build/tao")
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--requests", type=int, default=256)
    parser.add_argument("--seed", type=int, default=1701)
    args = parser.parse_args()
    vault = args.live_vault.resolve()
    paths, _ = parity.blood(args.index, vault)
    notes = sorted(p for p in paths if p.endswith(".md"))
    if not (1 <= args.requests <= len(notes)) or args.rounds < 1:
        parser.error(
            "Use positive rounds and a request count up to the number of notes."
        )
    names = random.Random(args.seed).sample(notes, args.requests)
    commands = [
        ["graph", "links", "--path", p, "--direction", "all", "--limit", "1000"]
        for p in names
    ]
    probes = {
        "rust": (rust_cli, Engine("rust", args.rust.resolve(), vault)),
        "blood": (
            blood_pipe,
            Engine("blood", args.blood.resolve(), vault, args.index.resolve()),
        ),
    }
    series = {key: [] for key in probes}
    projected = {}
    for i in range(args.rounds):
        for key in reversed(probes) if i % 2 else probes:
            probe, engine = probes[key]
            start = time.perf_counter_ns()
            rows = probe(engine, commands)
            series[key].append((time.perf_counter_ns() - start) / 1e6)
            if rows != projected.setdefault(key, rows):
                raise Failed("Projection changed during run")
    paired = list(zip(projected["rust"], projected["blood"], strict=True))
    if sum(map(len, projected["rust"])) == 0:
        raise Failed("No reference links")
    print(
        json.dumps(
            {
                "requests_per_batch": len(names),
                "seed": args.seed,
                "rounds": args.rounds,
                "identical_neighbour_sets": sum(a == b for a, b in paired),
                "missing_neighbours": sum(len(a - b) for a, b in paired),
                "additional_neighbours": sum(len(b - a) for a, b in paired),
                "common_neighbours": sum(len(a & b) for a, b in paired),
                "rust_repeated_cli_batch_ms": round(
                    statistics.median(series["rust"]), 3
                ),
                "blood_single_session_batch_ms": round(
                    statistics.median(series["blood"]), 3
                ),
                "median_paired_ratio": round(
                    statistics.median(
                        a / b for a, b in zip(series["rust"], series["blood"])
                    ),
                    2,
                ),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    try:
        run()
    except Failed as exc:
        sys.exit(str(exc))
    except (ValueError, OSError, KeyError, subprocess.TimeoutExpired):
        sys.exit("Benchmark failed. No private data printed.")
