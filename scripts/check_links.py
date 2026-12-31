#!/usr/bin/env -S uv run --python 3.15
"""Check every link row through the CLI against the independently decoded index."""

import argparse
import json
import random
import subprocess
import sys
import time
from collections import defaultdict, deque
from pathlib import Path

from control import BLOOD

sys.path.insert(0, str(BLOOD / "scripts"))
import parity


def distance(s, t, g):
    seen = {s}
    q = deque([(s, 0)])
    while q:
        a, dist = q.popleft()
        if a == t:
            return dist
        for x in g[a]:
            if x not in seen:
                seen.add(x)
                q.append((x, dist + 1))
    return -1


def verify_routes(exe, vault, index, paths, edges, forward, reverse):
    both = {p: forward[p] | reverse[p] for p in paths}
    rng = random.Random(1701)
    notes = sorted([x for x in paths if x.endswith(".md")])
    if len(notes) < 2:
        return 0, 0
    cases = [
        (s, t, d)
        for d in ["incoming", "outgoing", "all"]
        for s, t in [rng.sample(notes, 2) for i in range(180)]
    ]
    req = b"".join(
        (
            json.dumps(
                [
                    "graph",
                    "path",
                    "--from",
                    s,
                    "--to",
                    t,
                    "--direction",
                    d,
                    "--evidence",
                ]
            )
            + "\n"
        ).encode()
        for s, t, d in cases
    )
    raw = subprocess.check_output(
        [exe, "--vault-root", vault, "--index", index, "serve"],
        input=req,
        timeout=120,
        stderr=subprocess.DEVNULL,
    )
    n = 0
    for (s, t, d), response in zip(cases, raw.splitlines(), strict=True):
        a = json.loads(response)["data"]
        result = a["path"]
        parity.check(
            len(result) - 1
            == distance(
                s, t, {"incoming": reverse, "outgoing": forward, "all": both}[d]
            )
        )
        parity.check(len(a["evidence"]) == max(0, len(result) - 1))
        for i, e in enumerate(a["evidence"]):
            parity.check({e["path"], e["destination"]} == set(result[i : i + 2]))
            parity.check((e["path"], e["destination"]) in edges)
            n += 1
    return len(cases), n


def verify(exe, vault, index, baseline):
    paths, edges = parity.blood(baseline, vault)
    forward = defaultdict(set)
    reverse = defaultdict(set)
    for a, b in edges:
        forward[a].add(b)
        reverse[b].add(a)
    cases = [
        (name, dir_name, lookup[name])
        for name in sorted(paths)
        for dir_name, lookup in [("outgoing", forward), ("incoming", reverse)]
    ]
    limit = 10000
    results = []
    payload = bytearray()
    for p, d, expected in cases:
        for offset in range(0, max(1, len(expected)), limit):
            argv = [
                "graph",
                "links",
                "--path",
                p,
                "--direction",
                d,
                "--offset",
                str(offset),
                "--limit",
                str(limit),
            ]
            results.append((len(expected), sorted(expected)[offset : offset + limit]))
            payload.extend(json.dumps(argv, ensure_ascii=False).encode() + b"\n")
    start = time.perf_counter()
    raw = subprocess.run(
        [exe, "--vault-root", vault, "--index", index, "serve"],
        input=payload,
        capture_output=True,
        check=False,
        timeout=120,
    )
    elapsed = time.perf_counter() - start
    parity.check(raw.returncode == 0)
    for (degree, targets), row in zip(results, raw.stdout.splitlines(), strict=True):
        reply = json.loads(row)
        parity.check(
            reply["ok"]
            and reply["data"]["total"] == degree
            and [t["path"] for t in reply["data"]["items"]] == targets
        )
    routes, citations = verify_routes(exe, vault, index, paths, edges, forward, reverse)
    print(
        json.dumps(
            {
                "files": len(paths),
                "paths_checked": routes,
                "cited_hops_verified": citations,
                "directed_links": len(edges),
                "verified_queries": len(results),
                "process_seconds_excluding_client_decode": round(elapsed, 4),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-vault", type=Path, required=True)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument(
        "--binary",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "build/tao",
    )
    parser.add_argument("--baseline", type=Path, required=True)
    args = parser.parse_args()
    try:
        verify(args.binary, args.live_vault.resolve(), args.index, args.baseline)
    except (
        ValueError,
        KeyError,
        OSError,
        TypeError,
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
    ):
        sys.exit("Graph verification failed. No private data printed.")
