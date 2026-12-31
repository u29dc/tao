"""Behavioural checks on synthetic files. These are not a security certification."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from control import BLOOD

HERE = Path(__file__).resolve().parents[1]


def probe(home, binary, legacy):
    root = home / "data"
    root.mkdir()
    env = dict(os.environ, HOME=str(home), TAO_DATA_DIR=str(home), TMPDIR=str(home))
    index = home / "index"

    def call(*args, file=index):
        cmd = (
            [
                binary,
                *args,
                "--execution-mode",
                "direct",
                "--vault-root",
                root,
                "--db-path",
                file,
            ]
            if legacy
            else [binary, "--vault-root", root, "--index", file, *args]
        )
        out = subprocess.run(
            cmd,
            check=False,
            env={**env, "TAO_DB_PATH": str(file)},
            cwd=home,
            capture_output=True,
            timeout=15,
        )
        ok = out.returncode == 0 and json.loads(out.stdout)["ok"]
        return ok, out.stdout

    def readable(name, value):
        ok, body = call("doc", "read", "--path", name)
        return ok and value.encode() in body

    ignore = root / ".taoignore"
    ignore.write_text("Hidden.md\n")
    (root / "Hidden.md").write_text("hiddenfixture")
    (root / "Hello.md").write_text("visiblefixture")
    (root / "Stable.md").write_text("staysvisible")
    (home / "External.md").write_text("externalfixture")
    (root / "Outside.md").symlink_to(home / "External.md")
    if not call("vault", "reindex")[0] or not readable("Hello.md", "visiblefixture"):
        raise RuntimeError("control read failed")
    checks = {
        "ignored_note": not readable("Hidden.md", "hiddenfixture"),
        "outside_symlink": not readable("Outside.md", "externalfixture"),
        "unknown_flag": not call("search", "visiblefixture", "--scope-typo", "Other")[
            0
        ],
    }
    ignore.write_text("Hidden.md\nHello.md\n")
    checks["changed_exclusions_before_reindex"] = not readable(
        "Hello.md", "visiblefixture"
    )
    checks["updated_exclusions_after_reindex"] = (
        call("vault", "reindex")[0]
        and not readable("Hello.md", "visiblefixture")
        and readable("Stable.md", "staysvisible")
    )
    other = home / "unrelated"
    other.write_bytes(b"unrelated fixture")
    checks["foreign_index_preserved"] = (
        not call("vault", "reindex", file=other)[0]
        and other.read_bytes() == b"unrelated fixture"
    )
    return checks


if __name__ == "__main__":
    for label, binary in [
        ("old", Path(sys.argv[1]).resolve(strict=True)),
        ("blood", BLOOD / "build/tao"),
        ("rust", HERE / "target/release/tao"),
    ]:
        with tempfile.TemporaryDirectory(dir=HERE / ".local") as d:
            print(
                json.dumps({label: probe(Path(d), binary, label == "old")}), flush=True
            )
