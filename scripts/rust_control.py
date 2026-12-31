#!/usr/bin/env python3
"""Cold Rust Tao control. Reads an approved vault, never its index or daemon.

The old CLI publishes the graph before draining the PDF queue. Time the full
command and report both coverage and pending documents. More passes resume
the same private database and include the CLI's repeated reconciliation cost.
Only aggregate metrics leave the private temporary directory.
"""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

BASE = Path(__file__).resolve().parents[1] / ".local" / "rust-control"


def coverage(db):
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as con:
        inventory = con.execute(
            "SELECT count(*), sum(size_bytes), sum(is_markdown) FROM files"
        ).fetchone()
        pdf = dict(
            con.execute(
                "SELECT coverage,count(*) FROM content_documents "
                "WHERE format='pdf' GROUP BY coverage"
            )
        )
        jobs = dict(
            con.execute("SELECT state,count(*) FROM extraction_jobs GROUP BY state")
        )
        methods = dict(
            con.execute(
                "SELECT method,count(*) FROM content_segments "
                "WHERE locator_kind='page' GROUP BY method"
            )
        )
        text = con.execute(
            "SELECT count(DISTINCT file_id) FROM content_segments WHERE locator_kind='page'"
            " AND length(trim(text, char(9,10,11,12,13,32)))>0"
        ).fetchone()[0]
        count = sum(pdf.values())
        pending = sum(pdf.get(k, 0) for k in ("pending", "stale"))
        return {
            "files": inventory[0],
            "file_bytes": inventory[1],
            "markdown_files": inventory[2],
            "pdfs": count,
            "pdfs_with_text": text,
            "pdf_coverage": pdf,
            "pdf_page_methods": methods,
            "jobs": jobs,
            "work_remaining": bool(
                pending or any(jobs.get(k, 0) for k in ("queued", "running", "retry"))
            ),
        }


def run(args, work):
    vault = args.live_vault.resolve(strict=True)
    db, tmp = work / "cold.sqlite", work / "tmp"
    tmp.mkdir(mode=0o700)
    env = dict(
        os.environ,
        TAO_DATA_DIR=str(work),
        TAO_DB_PATH=str(db),
        TMPDIR=str(tmp),
        SQLITE_TMPDIR=str(tmp),
    )
    prefix = [
        str(args.rust.resolve(strict=True)),
        "--execution-mode",
        "direct",
        "--vault-root",
        str(vault),
        "--db-path",
        str(db),
    ]

    def call(*command):
        start = time.perf_counter_ns()
        result = subprocess.run(
            [prefix[0], *command, *prefix[1:]],
            cwd=work,
            env=env,
            capture_output=True,
            check=True,
            timeout=3605,
        )
        seconds = (time.perf_counter_ns() - start) / 1e9
        result = json.loads(result.stdout)
        if result["ok"] is not True:
            raise RuntimeError("Rust CLI returned an error")
        return result["data"], seconds

    cfg, _ = call("config", "show")
    if (
        cfg["vault_root"] != str(vault)
        or cfg["db_path"] != str(db)
        or cfg["data_dir"] != str(work)
        or db.exists()
    ):
        raise RuntimeError("unverified storage isolation")

    passes = []
    for i in range(args.passes):
        window = args.wait_seconds if not i else args.resume_seconds
        data, seconds = call(
            "vault",
            "reindex",
            "--wait-content-ms",
            str(window * 1000),
            "--timeout-ms",
            "3600000",
        )
        stats = coverage(db)
        if (
            data["index_complete"] is not True
            or data["indexed_files"] != stats["files"]
            or (not i and data["mode"] != "full_rebuild")
        ):
            raise RuntimeError("unverified inventory")
        passes.append(
            {
                "content_window_seconds": window,
                "elapsed_seconds": seconds,
                "rust_content_complete": data["content_complete"],
                **stats,
            }
        )
        if not stats["work_remaining"]:
            break
    return {
        "storage": "fresh direct SQLite, no OS cache flush",
        "elapsed_command_seconds": sum(s["elapsed_seconds"] for s in passes),
        "passes": passes,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--live-vault", type=Path, required=True)
    p.add_argument("--rust", type=Path, required=True)
    p.add_argument("--wait-seconds", type=int, default=180)
    p.add_argument(
        "--passes",
        type=int,
        default=1,
        help="Maximum number of serial calls. Stops once no jobs remain.",
    )
    p.add_argument(
        "--resume-seconds",
        type=int,
        default=600,
        help="Content processing window for each additional call (default 600).",
    )
    args = p.parse_args()
    if (
        not 0 <= args.wait_seconds <= 600
        or not 0 <= args.resume_seconds <= 600
        or args.passes < 1
    ):
        p.error("Use a window of 0 to 600 seconds and a positive number of passes.")
    os.umask(0o077)
    vault = args.live_vault.resolve(strict=True)
    if not vault.is_dir() or BASE.resolve().is_relative_to(vault):
        raise RuntimeError("invalid input root")
    for path in [BASE.parent, BASE]:
        path.mkdir(mode=0o700, exist_ok=True)
        if (
            path.is_symlink()
            or path.stat().st_mode & 0o077
            or path.stat().st_uid != os.getuid()
        ):
            raise RuntimeError("non-private working directory")
    with tempfile.TemporaryDirectory(dir=BASE) as directory:
        result = run(args, Path(directory))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (
        OSError,
        RuntimeError,
        ValueError,
        KeyError,
        sqlite3.Error,
        subprocess.SubprocessError,
    ) as exc:
        sys.exit(
            f"Rust control failed ({type(exc).__name__}). Private diagnostics withheld."
        )
