"""Benchmark a local legacy executable with a temporary generated vault and DB."""

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from fixture import scale

HERE = Path(__file__).resolve().parents[1]


def trial(work, binary, count):
    root = work / "data"
    paths = scale.names(count)
    scale.generate(root, paths)
    home = work / "state"
    folder = home / ".tao"
    folder.mkdir(parents=True)
    db = folder / "index.sqlite"
    tmp = home / "tmp"
    tmp.mkdir()
    env = dict(
        os.environ,
        HOME=str(home),
        TAO_DATA_DIR=str(home),
        TAO_DB_PATH=str(db),
        TMPDIR=str(tmp),
        SQLITE_TMPDIR=str(tmp),
    )
    flags = ["--execution-mode", "direct", "--vault-root", root, "--db-path", db]

    def call(*args):
        start = time.perf_counter_ns()
        with tempfile.TemporaryFile(dir=home) as output:
            with subprocess.Popen(
                [binary, *args, *flags], env=env, cwd=home, stdout=output
            ) as child:
                _, status, usage = os.wait4(child.pid, 0)
                child.returncode = os.waitstatus_to_exitcode(status)
            output.seek(0)
            row = output.read()
        ms = (time.perf_counter_ns() - start) / 1e6
        obj = json.loads(row)
        if not obj["ok"]:
            if "index preparation requires" in obj["error"]["message"]:
                raise OverflowError("256 MiB index preparation limit")
            raise RuntimeError("CLI failed")
        obj["data"]["peak_mib"] = round(usage.ru_maxrss / 2**20, 2)
        return ms, obj["data"]

    _, cfg = call("config", "show")
    scale.check(
        (cfg["vault_root"], cfg["db_path"], cfg["data_dir"])
        == tuple(map(str, (root, db, home)))
        and not db.exists(),
        "Unverified storage isolation",
    )
    results = {}
    for phase in ["cold", "unchanged", "changed"]:
        edit = phase == "changed"
        if edit:
            (root / paths[scale.FIRST_EDIT]).write_text(
                scale.note(scale.FIRST_EDIT, paths, True)
            )
        ms, info = call("vault", "reindex", "--timeout-ms", "178000")
        size = db.stat().st_size
        total = sum(p.stat().st_size for p in folder.glob("index.sqlite*"))
        names, edges = scale.parity.rust(home)
        correct = sum(
            (name, paths[j]) in edges
            for i, name in enumerate(paths)
            for j in scale.targets(i, len(paths) - 2, edit)
        )
        results[phase] = {
            "ms": round(ms, 3),
            "files": len(names),
            "same_names": set(paths) == names,
            "edges": len(edges),
            "matching_edges": correct,
            "peak_mib": info["peak_mib"],
            "expected_edges": count * 6 - (14 if edit else 10),
            "sqlite_bytes": size,
            "total_bytes": total,
        }
        del names, edges
    return results


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=HERE / ".local") as folder:
        print(
            json.dumps(
                trial(
                    Path(folder),
                    Path(sys.argv[1]).resolve(strict=True),
                    int(sys.argv[2]),
                ),
                indent=2,
            )
        )
