"""Identical query inputs and processes, verified response paths. No document output."""

import argparse
import json
import random
import statistics
import subprocess
import time
from pathlib import Path

from control import BLOOD
from fixture import scale

ROOT = Path(__file__).resolve().parents[1]


def commands(a, query):
    return [
        (
            [
                BLOOD / "build/tao",
                "--vault-root",
                a.vault_root,
                "--index",
                a.baseline,
            ],
            query,
        ),
        (
            [
                ROOT / "target/release/tao",
                "--vault-root",
                a.vault_root,
                "--index",
                a.index,
            ],
            query,
        ),
    ]


def parse(item):
    reply = json.loads(item)
    scale.check(reply["ok"], "Invalid reply")
    data = reply["data"]
    if "path" in data:
        return data["path"]
    return [i["path"] if isinstance(i, dict) else i for i in data["items"]]


def dispatch(cmd, work, style):
    start = time.perf_counter_ns()
    if style == "startup":
        out = [subprocess.check_output([*cmd, *args], timeout=10) for args in work]
    else:
        jobs = [json.dumps(args, ensure_ascii=False).encode() + b"\n" for args in work]
        if style == "batch":
            out = subprocess.check_output(
                [*cmd, "serve"], input=b"".join(jobs), timeout=30
            ).splitlines()
        else:
            with subprocess.Popen(
                [*cmd, "serve"], stdin=subprocess.PIPE, stdout=subprocess.PIPE
            ) as child:
                child.stdin.write(jobs[0])
                child.stdin.flush()
                parse(child.stdout.readline())
                start = time.perf_counter_ns()
                out = []
                for request in jobs:
                    child.stdin.write(request)
                    child.stdin.flush()
                    out.append(child.stdout.readline())
                elapsed = (time.perf_counter_ns() - start) / 1e6
                child.stdin.close()
                scale.check(child.wait(timeout=30) == 0, "Server exited with error")
    if style != "session":
        elapsed = (time.perf_counter_ns() - start) / 1e6
    scale.check(len(work) == len(out), "Dropped replies")
    return elapsed, [parse(item) for item in out]


def measure(a, jobs):
    results = {}
    for style in ["startup", "batch", "session"]:
        samples = [[], []]
        matches = 0
        ordered = 0
        work = jobs[:16] if style == "startup" else jobs
        for r in range(a.rounds):
            output = [None, None]
            pairs = commands(a, work)
            for i in [0, 1] if r % 2 == 0 else [1, 0]:
                ms, rows = dispatch(*pairs[i], style)
                output[i] = rows
                samples[i].append(ms)
            matches = min(
                matches if r else len(work),
                sum(sorted(x) == sorted(y) for x, y in zip(*output, strict=True)),
            )
            ordered = min(
                ordered if r else len(work),
                sum(x == y for x, y in zip(*output, strict=True)),
            )
        old, new = map(statistics.median, samples)
        results[style] = {
            "count": len(work),
            "sets_equal": matches,
            "same_order": ordered,
            "blood_ms": round(old, 3),
            "rust_ms": round(new, 3),
            "speedup": round(old / new, 3),
        }
    return results


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--vault-root", type=Path, required=True)
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--index", type=Path, required=True)
    p.add_argument("--rounds", type=int, default=5)
    args = p.parse_args()
    args.vault_root = args.vault_root.resolve()
    paths, _ = scale.parity.blood(args.baseline, args.vault_root)
    selected = random.Random(1701).sample(
        sorted(name for name in paths if name.endswith(".md")), 256
    )
    graph = [
        ["graph", "links", "--path", s, "--direction", "all", "--limit", "1000"]
        for s in selected
    ]
    paths = [
        [
            "graph",
            "path",
            "--from",
            s,
            "--to",
            selected[(i + 83) % len(selected)],
            "--direction",
            "all",
        ]
        for i, s in enumerate(selected)
    ]
    terms = "design project plan estimate final reference receipt code licence review register transfer payment update file vault"
    search = [["search", word, "--limit", "10"] for word in terms.split()] * 16
    print(
        json.dumps(
            {
                "links": measure(args, graph),
                "routes": measure(args, paths),
                "search": measure(args, search),
            },
            indent=2,
        )
    )
