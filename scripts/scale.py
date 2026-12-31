#!/usr/bin/env python3
"""Generate and fully check a temporary Markdown graph. No live vault inputs.

Wall time and peak RSS apply to each native process, including startup. The
first build starts without a snapshot. OS file caches are not flushed. Graph
verification, generation and deletion run outside these measurements.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time
from collections import deque
from itertools import pairwise
from pathlib import Path
from urllib.parse import quote

if __package__:
    from . import parity
else:
    import parity

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "build" / "tao"
TWINS = ("east/Echo.md", "west/Echo.md")
STEPS = (1, 7, 23, 61, 127, 251)
FIRST_EDIT = 37


def check(condition, message):
    if not condition:
        raise ValueError(message)


def private_folder(parent):
    """Fail before generating anything in a symlink or a shared directory."""
    parent.mkdir(mode=0o700, exist_ok=True)
    info = parent.lstat()
    check(
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.getuid()
        and not info.st_mode & 0o077,
        "Require a private directory owned by this user",
    )
    return parent


def names(size):
    # A ring of uniquely named notes and two equidistant ambiguous candidates.
    return (
        tuple(f"notes/group {i // 128:04d}/note {i:06d}.md" for i in range(size - 2))
        + TWINS
    )


def targets(i, ring, edited):
    if i >= ring:
        return (0,)
    if edited and i == FIRST_EDIT:
        return (ring, ring + 1)
    return tuple((i + step) % ring for step in STEPS)


def note(i, paths, edited=False):
    ring = len(paths) - 2
    if i >= ring:
        return "---\naliases: [双子]\n---\n# Echo\n[[note 000000]]\n"
    if edited and i == FIRST_EDIT:
        return (
            f'---\naliases: ["Café 図 {i}"]\n---\n# Details\nUpdated ^idea\n'
            "[[east/Echo]] and [[west/Echo]]\n"
        )

    a, b, c, d, e, f = targets(i, ring, False)
    relative = quote(os.path.relpath(paths[c], Path(paths[i]).parent))
    extra = ""
    if i == 0:
        extra = "[[Echo]] [[双子]] [[Missing]]\n"
    return (
        f'---\naliases: ["Café 図 {i}"]\ntags: [test, scale]\n'
        f'up: "[[{paths[a][:-3]}|Next]]"\n---\n'
        f"# Details\nResearch 東京 {i} ^idea\n"
        f"[[note {b:06d}#Details]] [relative]({relative}#Details)\n"
        f"![[note {d:06d}#^idea]] [[Cafe\u0301 図 {e}]]\n"
        f"[root](/{quote(paths[f])}) [[note {a:06d}]]\n"
        "- [ ] Check the proposal\n"
        "Visible `[[Ignored]]` <!-- [[Omitted]] -->\n"
        "[external](https://example.invalid/only-a-test)\n"
        "```md\n[[Suppressed]]\n```\n" + extra
    )


def generate(vault, paths):
    for folder in sorted({Path(p).parent for p in paths}):
        (vault / folder).mkdir(parents=True)
    for i, path in enumerate(paths):
        (vault / path).write_text(note(i, paths), encoding="utf-8")
    (vault / ".taoignore").write_text("ignored/\n", encoding="utf-8")
    (vault / "ignored").mkdir()
    (vault / "ignored/Extra.md").write_text("[[Echo]]", encoding="utf-8")


def distance(start, end, ring, edited):
    """BFS on the mathematical graph, independent of rendered syntax and CLI."""
    seen = {start}
    work = deque([(start, 0)])
    while work:
        node, depth = work.popleft()
        if node == end:
            return depth
        for neighbor in targets(node, ring, edited):
            if neighbor not in seen:
                seen.add(neighbor)
                work.append((neighbor, depth + 1))
    return None


def timeout(*_):
    raise TimeoutError("Native index exceeded the time budget")


def snapshot(command, home, env):
    """wait4 gives one native process's peak, not a cumulative child maximum."""
    with tempfile.TemporaryFile(dir=home) as output:
        previous = signal.signal(signal.SIGALRM, timeout)
        start = time.perf_counter_ns()
        try:
            with subprocess.Popen(
                [*command, "vault", "reindex"],
                cwd=home,
                env=env,
                stdout=output,
                stderr=subprocess.DEVNULL,
                stdin=subprocess.DEVNULL,
            ) as proc:
                signal.alarm(600)
                try:
                    _, status, usage = os.wait4(proc.pid, 0)
                except BaseException:
                    proc.kill()
                    raise
                finally:
                    signal.alarm(0)
                proc.returncode = os.waitstatus_to_exitcode(status)
        finally:
            signal.signal(signal.SIGALRM, previous)
        elapsed = (time.perf_counter_ns() - start) / 1e6
        check(proc.returncode == 0, f"Native indexer exited {proc.returncode}")
        output.seek(0)
        reply = json.load(output)
    check(reply["ok"], "Native indexer failed")
    scale = 1 if sys.platform == "darwin" else 1024
    return reply["data"], {
        "wall_ms": round(elapsed, 2),
        "peak_rss_mib": round(usage.ru_maxrss * scale / (1024**2), 2),
        "index_bytes": reply["data"]["index_bytes"],
    }


def verify(vault, index, paths, edited, invoke):
    # The format reader also validates the transpose, sort order and unique IDs.
    files, edges = parity.blood(index, vault)
    check(set(paths) == files, "Inventory mismatch")
    ring = len(paths) - 2
    count = len(edges)
    for i, source in enumerate(paths):
        for j in targets(i, ring, edited):
            check((source, paths[j]) in edges, f"Missing synthetic edge {i} -> {j}")
            edges.remove((source, paths[j]))
    check(not edges, f"Unexpected synthetic edges: {len(edges)}")

    issues = invoke("graph", "audit", "--kind", "issues")
    check(issues["total"] == 3, "Unexpected diagnostic count")
    entries = {
        (r["path"], r["target"], r["status"], r["candidates"]) for r in issues["items"]
    }
    expected = {
        (paths[0], "Echo", "ambiguous", 2),
        (paths[0], "双子", "ambiguous", 2),
        (paths[0], "Missing", "unresolved", 0),
    }
    check(entries == expected, "Wrong ambiguity or missing-link diagnostics")
    ids = {p: i for i, p in enumerate(paths)}
    for start, end in ((0, ring // 2), (FIRST_EDIT, ring), (ring + 1, 1), (0, 0)):
        data = invoke(
            "graph",
            "path",
            "--from",
            paths[start],
            "--to",
            paths[end],
            "--direction",
            "outgoing",
        )
        actual = [ids[p] for p in data["path"]]
        expected_hops = distance(start, end, ring, edited)
        check(data["found"] == (expected_hops is not None), "Wrong reachability")
        if expected_hops is None:
            check(not actual, "Unexpected route")
            continue
        check(
            len(actual) == expected_hops + 1
            and actual[0] == start
            and actual[-1] == end,
            "Wrong directed shortest path",
        )
        check(
            all(b in targets(a, ring, edited) for a, b in pairwise(actual)),
            "Invented path hop",
        )
    return count


def run(size):
    check(256 <= size <= 100_000, "Choose 256 to 100000 documents")
    local = private_folder(ROOT / ".local")
    sandbox = private_folder(local / "scale-sandbox")
    digest = hashlib.sha256(BINARY.read_bytes()).hexdigest()
    paths = names(size)
    report = {
        "synthetic_markdown_files": size,
        "binary_sha256": digest,
        "cold_definition": "no prior snapshot, OS caches untouched",
        "verification": "exact inventory, every directed edge, transpose, issues and four BFS paths per build",
    }
    with tempfile.TemporaryDirectory(dir=sandbox) as tmp:
        home = Path(tmp).resolve()
        vault = home / "vault"
        vault.mkdir(mode=0o700)
        generate(vault, paths)
        index = home / "snapshot.bin"
        command = [BINARY, "--vault-root", vault, "--index", index]
        env = {"HOME": str(home), "TMPDIR": str(home), "PATH": os.defpath}

        def invoke(*args):
            proc = subprocess.run(
                [*command, *args],
                cwd=home,
                env=env,
                capture_output=True,
                timeout=60,
                check=False,
            )
            check(proc.returncode == 0, "Probe failed")
            reply = json.loads(proc.stdout)
            check(reply["ok"], "Probe refused")
            return reply["data"]

        original = None
        for stage in ("cold", "noop", "one_note_edit"):
            edited = stage == "one_note_edit"
            if edited:
                (vault / paths[FIRST_EDIT]).write_text(
                    note(FIRST_EDIT, paths, True), encoding="utf-8"
                )
                check(not invoke("vault", "preflight")["current"], "Missed edit")
            data, metrics = snapshot(command, home, env)
            check(data["rebuilt"] == (stage != "noop"), "Wrong rebuild decision")
            check(
                index.stat().st_mode & 0o777 == 0o600,
                "Private snapshot permissions required",
            )
            check(invoke("vault", "preflight")["current"], "Snapshot is stale")
            current = index.stat()
            signature = (current.st_ino, current.st_mtime_ns, current.st_size)
            if stage == "noop":
                check(signature == original, "Unchanged snapshot was rewritten")
            original = signature
            count = verify(vault, index, paths, edited, invoke)
            stats = data["stats"]
            check(
                stats["edges"] == count
                and stats["files_total"] == size
                and stats["unreadable"] == 0,
                "Health mismatch",
            )
            report[stage] = {**metrics, "verified_edges": count}
    check(
        hashlib.sha256(BINARY.read_bytes()).hexdigest() == digest,
        "Binary changed during run",
    )
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=int, default=12_000)
    try:
        print(json.dumps(run(parser.parse_args().size), indent=2))
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(
            "Benchmark failed:",
            exc if type(exc) is ValueError else type(exc).__name__,
            file=sys.stderr,
        )
        sys.exit(1)
