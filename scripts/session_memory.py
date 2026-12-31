"""Compare query memory with matching paths. Emit aggregate measurements only."""

import argparse
import json
import os
import random
import statistics
import subprocess
import tempfile
from pathlib import Path

from fixture import scale
from queries import commands, parse


def run(cmd, jobs):
    payload = b"".join(json.dumps(job).encode() + b"\n" for job in jobs)
    with tempfile.TemporaryFile() as data, tempfile.TemporaryFile() as out:
        data.write(payload)
        data.seek(0)
        with subprocess.Popen([*cmd, "serve"], stdin=data, stdout=out) as c:
            _, status, usage = os.wait4(c.pid, 0)
            c.returncode = os.waitstatus_to_exitcode(status)
            scale.check(c.returncode == 0, "Reader failed")
        out.seek(0)
        rows = [parse(line) for line in out]
        scale.check(len(rows) == len(jobs), "Missing results")
        return usage.ru_maxrss / 2**20, rows


def main(a):
    paths, _ = scale.parity.blood(a.baseline, a.vault_root)
    selected = random.Random(1701).sample(
        sorted(p for p in paths if p.endswith(".md")), 256
    )
    links = [
        ["graph", "links", "--path", p, "--limit", "1000", "--direction", "all"]
        for p in selected
    ]
    words = "design project plan estimate final reference receipt code licence review register transfer payment update file vault"
    searches = [["search", word, "--limit", "10"] for word in words.split()] * 16
    result = {}
    for label, jobs in [
        ("links", links),
        ("search", searches),
        ("both", links + searches),
    ]:
        peaks = [[], []]
        for i in range(5):
            outputs = [None, None]
            pairs = commands(a, jobs)
            for j in (0, 1) if i % 2 == 0 else (1, 0):
                peak, outputs[j] = run(*pairs[j])
                peaks[j].append(peak)
            scale.check(outputs[0] == outputs[1], "Query results diverged")
        result[label] = {
            k: round(statistics.median(v), 2)
            for k, v in zip(["blood_mib", "rust_mib"], peaks, strict=True)
        }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--vault-root", type=Path, required=True)
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--index", type=Path, required=True)
    args = p.parse_args()
    args.vault_root = args.vault_root.resolve()
    main(args)
