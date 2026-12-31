"""Head-to-head G2/G3 on an identical generated tree, using a separate graph oracle."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path

from control import BLOOD
from fixture import scale

HERE = Path(__file__).resolve().parents[1]


def run(cmd):
    return json.loads(subprocess.check_output(cmd, timeout=180))["data"]


def rust_graph(cmd, paths, edited):
    # Independently build the exact transpose too. Check it as a sorted list of
    # unique IDs rather than comparing only edge counts or weak connectivity.
    n = len(paths) - 2
    names = sorted(paths)
    ids = {name: i for i, name in enumerate(names)}
    aliases = [ids[path] for path in paths]
    old = {name: i for i, name in enumerate(paths)}
    incoming = [[] for _ in names]
    for i, name in enumerate(names):
        for j in scale.targets(old[name], n, edited):
            incoming[aliases[j]].append(i)
    edges = set()
    with subprocess.Popen([*cmd, "dump"], stdout=subprocess.PIPE) as child:
        for k, name in enumerate(names):
            row = json.loads(child.stdout.readline())
            scale.check(name == row["path"], "Wrong name")
            scale.check(row["incoming"] == incoming[k], "Bad transpose")
            for dest in row["out"]:
                edges.add((name, names[dest]))
        scale.check(not child.stdout.read() and child.wait() == 0, "Extra data")
    return set(names), edges


def timed(command, folder):
    with tempfile.TemporaryFile(dir=folder) as output:
        start = time.perf_counter_ns()
        with subprocess.Popen(command, stdout=output) as child:
            _, status, usage = os.wait4(child.pid, 0)
            elapsed = (time.perf_counter_ns() - start) / 1e6
            child.returncode = os.waitstatus_to_exitcode(status)
        scale.check(not child.returncode, "Indexer failed")
        output.seek(0)
        result = json.load(output)
        scale.check(result["ok"], "Invalid index")
    return {"ms": round(elapsed, 3), "peak_mib": round(usage.ru_maxrss / 2**20, 2)}


def exercise(home, count, rounds):
    vault = home / "data"
    paths = scale.names(count)
    scale.generate(vault, paths)
    engines = {
        "blood": BLOOD / "build/tao",
        "rust": HERE / "target/release/tao",
    }
    result = {k: [] for k in engines}
    for rep in range(rounds):
        for name in list(engines) if rep % 2 == 0 else list(engines)[::-1]:
            binary = engines[name]
            digest = hashlib.sha256(binary.read_bytes()).digest()
            index = home / f"{name}-{rep}.idx"
            cmd = [binary, "--vault-root", vault, "--index", index]
            trial = {}
            for phase in ("cold", "unchanged", "changed"):
                if phase == "changed":
                    (vault / paths[scale.FIRST_EDIT]).write_text(
                        scale.note(scale.FIRST_EDIT, paths, True), encoding="utf-8"
                    )
                report = timed([*cmd, "vault", "reindex"], home)
                report["bytes"] = sum(
                    p.stat().st_size for p in home.glob(index.name + "*")
                )
                signature = index.stat().st_ino, index.stat().st_mtime_ns
                if phase == "cold":
                    cold = signature
                if phase == "unchanged":
                    scale.check(signature == cold, "Unchanged snapshot was rewritten")
                else:
                    original = scale.parity.blood
                    try:
                        if name == "rust":
                            scale.parity.blood = lambda *_, cmd=cmd, phase=phase: (
                                rust_graph(cmd, paths, phase == "changed")
                            )
                        report["edges"] = scale.verify(
                            vault,
                            index,
                            paths,
                            phase == "changed",
                            lambda *args, cmd=cmd: run([*cmd, *args]),
                        )
                    finally:
                        scale.parity.blood = original
                trial[phase] = report
            (vault / paths[scale.FIRST_EDIT]).write_text(
                scale.note(scale.FIRST_EDIT, paths), encoding="utf-8"
            )
            scale.check(
                hashlib.sha256(binary.read_bytes()).digest() == digest, "Binary changed"
            )
            result[name].append(trial)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--size", type=int, default=100000)
    parser.add_argument("--rounds", type=int, default=1)
    args = parser.parse_args()
    scale.check(
        256 <= args.size <= 100000 and 0 < args.rounds <= 10, "Invalid test size"
    )
    with tempfile.TemporaryDirectory(dir=HERE / ".local") as folder:
        print(json.dumps(exercise(Path(folder), args.size, args.rounds), indent=2))
