#!/usr/bin/env python3
"""Reproducible warm-index CLI comparisons. Prints only numeric or fixed metadata.

Example (after indexing separately):
    python3 scripts/benchmark.py --rust "$RUST_TAO" --live-vault "$V" --index "$I" --rounds 21

Each CLI sample includes one process launch, work, JSON encoding, stdout/stderr
capture and exit. Parsing and verification happen outside the timed region. The
same argument values run on both CLIs. --warm also measures a persistent Blood
server over pipes, including client JSON encoding and decoding.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import select
import sqlite3
import statistics
import subprocess
import sys
import time
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Failed(Exception):
    """Only use fixed strings/case labels in diagnostics; never echo child output."""


@dataclass(frozen=True)
class Engine:
    name: str
    binary: Path
    vault: Path
    index: Path | None = None
    bypass: bool = False

    def argv(self, command):
        root = ["--vault-root", str(self.vault)]
        if self.name == "rust":
            return [str(self.binary), *command, *root] + (
                ["--no-result-cache"] if self.bypass else []
            )
        return [str(self.binary), *root, "--index", str(self.index), *command]


def invoke(argv, label, *, envelope=True, states=None):
    start = time.perf_counter_ns()
    try:
        proc = subprocess.run(
            argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=60, check=False
        )
    except (OSError, subprocess.TimeoutExpired):
        raise Failed(f"{label}: process failed or timed out") from None
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if proc.returncode:
        raise Failed(f"{label}: exit code {proc.returncode}")
    if not envelope:
        return elapsed
    return elapsed, len(proc.stdout), decode(proc.stdout, label, states)


def decode(raw, label, states=None):
    try:
        body = json.loads(raw)
        if body["ok"] is not True or not isinstance(body["data"], dict):
            raise ValueError()
    except (ValueError, KeyError, TypeError):
        raise Failed(f"{label}: invalid success envelope") from None
    if states is not None:
        runtime = body.get("meta", {}).get("runtime", {})
        backend, cache = runtime.get("backend"), runtime.get("resultCache")
        if backend not in ("daemon", "direct"):
            backend = "other"
        if cache not in ("hit", "miss", "bypass"):
            cache = "unknown"
        states[f"{backend}_{cache}"] += 1
    return body["data"]


@contextmanager
def serve(blood):
    """One private child. Its startup and shutdown are outside all timed samples."""
    child = subprocess.Popen(
        blood.argv(["serve"]),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    try:
        yield child
    finally:
        try:
            child.stdin.close()
            child.wait(timeout=5)
        except (OSError, subprocess.TimeoutExpired):
            child.kill()
            child.wait()
        finally:
            child.stdout.close()
    if child.returncode:
        raise Failed("Blood server failed to exit cleanly")


def exchange(child, cmd):
    # One request outstanding at a time. Include JSON request and response
    # processing and both pipes, with a timeout on an incomplete line.
    start = time.perf_counter_ns()
    deadline = time.monotonic() + 60
    child.stdin.write((json.dumps(cmd, ensure_ascii=False) + "\n").encode())
    child.stdin.flush()
    fd = child.stdout.fileno()
    response = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
            raise Failed("Blood server timed out")
        chunk = os.read(fd, 65536)
        if not chunk or len(response) + len(chunk) > 64 * 1024 * 1024:
            raise Failed("Invalid Blood server response size or EOF")
        response.extend(chunk)
        if b"\n" in chunk:
            if not chunk.endswith(b"\n"):
                raise Failed("Unexpected extra Blood server output")
            break
    data = decode(response, "Blood server")
    return (time.perf_counter_ns() - start) / 1e6, len(response), data


def walk_paths(data):
    # Rust returns traversed edges, Blood returns visited nodes.
    return {
        edge[key]
        for edge in data["items"]
        for key in ("source_path", "target_path")
        if edge.get(key)
    }


def validate_path(root, relative, suffix):
    if not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
        raise Failed("Use vault-relative paths for probes")
    source = root / relative
    if (
        source.suffix.lower() != suffix
        or not source.resolve().is_relative_to(root)
        or not source.is_file()
        or source.is_symlink()
    ):
        raise Failed(f"Probe is not a regular {suffix} file inside this vault")


def pdf_probe(root, pdf_note):
    if pdf_note == "auto":
        # Deterministic and limited to a native one-page text sample. Avoid
        # asking for OCR or pulling a filename into a tracked config file.
        uri = (root / ".tao/index.sqlite").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            row = db.execute("""
                SELECT f.normalized_path FROM files f
                JOIN content_documents d USING(file_id) JOIN content_segments s USING(file_id)
                WHERE d.format='pdf' AND d.coverage='complete' AND d.served_revision=d.desired_revision
                AND s.ordinal=1 AND s.method='native' AND s.coverage='complete'
                AND length(s.text) >= 64
                AND NOT EXISTS(SELECT 1 FROM content_segments more
                               WHERE more.file_id=f.file_id AND more.ordinal>1)
                ORDER BY f.normalized_path LIMIT 1""").fetchone()
        if row is None:
            raise Failed("No complete one-page native PDF in Rust index")
        pdf_note = row[0]
    validate_path(root, pdf_note, ".pdf")
    return ["doc", "read", "--path", pdf_note]


def workloads(engine, note):
    if note is None:
        # Generic entry point, never hard-code a private note name.
        files = (
            p
            for p in sorted(engine.vault.glob("*.md"))
            if p.is_file() and not p.is_symlink() and not p.name.startswith(".")
        )
        note = next((p.name for p in files), None)
    validate_path(engine.vault, note, ".md")
    walk = ["graph", "walk", "--path", note, "--depth", "2", "--limit", "100"]
    sample = invoke(engine.argv(walk), "rust walk selection")[2]
    # Pick the furthest resolved Markdown neighbor deterministically. No
    # queries chosen by timing or relative speed.
    distances = {}
    for edge in sample["items"]:
        key = "source_path" if edge["direction"] == "incoming" else "target_path"
        target = edge.get(key)
        if (
            edge.get("resolved")
            and target
            and target.endswith(".md")
            and target != note
        ):
            distances.setdefault(target, edge["depth"])
    if not distances:
        raise Failed("Entry point has no Markdown neighbors, use --note")
    target = min(distances, key=lambda path: (-distances[path], path))
    return {
        "health": ["health"],
        "read": ["doc", "read", "--path", note],
        "links": ["graph", "links", "--path", note, "--direction", "all"],
        "walk": walk,
        "path": ["graph", "path", "--from", note, "--to", target],
        "orphans": ["graph", "audit", "--kind", "orphans"],
        "search": ["search", Path(note).stem, "--limit", "10"],
    }


def projection(case, engine, command, data):
    """Project dissimilar payloads to testable facts. Fail closed on empty work."""
    rust = engine == "rust"
    if case == "health":
        stats = data["stats"]
        counts = (stats["files_total"], stats["markdown_files"])
        if not all(type(n) is int for n in counts) or not (0 < counts[1] <= counts[0]):
            raise Failed("Empty or inconsistent inventory")
        return counts
    if case == "pdf":
        if rust:
            if (
                data["stale"]
                or data["coverage"] != "complete"
                or data["total_segments"] != 1
                or data["segments"][0]["method"] != "native"
            ):
                raise Failed("PDF must be one complete current Rust-native page")
            text = data["segments"][0]["text"]
            cached = True
        else:
            if (
                data["index_current"] is not True
                or data["truncated"]
                or data["page"] != 1
            ):
                raise Failed("Stale, partial or wrong PDF page in Blood")
            text = data["content"]
            cached = data["cached"] is True
        if not text.strip():
            raise Failed("Empty PDF text")
        return text, cached
    if case == "read":
        text = "".join(r["text"] for r in data["segments"]) if rust else data["content"]
        if not isinstance(text, str) or not text:
            raise Failed("Empty document")
        return text
    if case == "path":
        paths = data["path"]
        if (
            not isinstance(paths, list)
            or not paths
            or paths[0] != command[3]
            or paths[-1] != command[5]
        ):
            raise Failed("Path endpoints missing or incorrect")
        return tuple(paths)
    if case == "walk" and rust:
        paths = walk_paths(data)
    else:
        rows = data["candidates"] if rust and case == "search" else data["items"]
        paths = {row["path"] for row in rows if row.get("path")}
    if case == "walk":
        paths.discard(command[3])
    if case == "orphans":
        if data.get("total", len(paths)) != len(paths):
            raise Failed("Orphan window truncated; full-set comparison unavailable")
    elif not paths:
        raise Failed(f"Empty {case} results")
    return frozenset(paths)


def compare(case, a, b):
    if case == "health":
        return {"same_inventory_counts": a == b, "rust": a, "blood": b}
    if case == "pdf":
        return {
            "same_text": a[0] == b[0],
            "same_words": a[0].split() == b[0].split(),
            "rust_characters": len(a[0]),
            "blood_characters": len(b[0]),
            "rust_indexed_text": True,
            "blood_indexed_text": b[1],
        }
    if case == "read":
        return {
            "same_text": a == b,
            "common_window_matches": a.startswith(b) or b.startswith(a),
            "rust_characters": len(a),
            "blood_characters": len(b),
        }
    if case == "path":
        return {
            "same_path": a == b,
            "same_hops": len(a) == len(b),
            "rust_hops": len(a) - 1,
            "blood_hops": len(b) - 1,
        }
    return {
        "same_path_set": a == b,
        "common": len(a & b),
        "rust": len(a),
        "blood": len(b),
    }


def summary(values):
    ordered = sorted(values)
    return {
        "median_ms": round(statistics.median(ordered), 4),
        "p95_ms": round(ordered[math.ceil(0.95 * len(ordered)) - 1], 4),
    }


def run(engines, cases, rounds, warmups, seed, server=None):
    rng = random.Random(seed)
    names = {e.name: e for e in engines}
    if server:
        names["blood_serve"] = None
    samples = {c: {name: [] for name in names} for c in cases}
    payloads = {c: {name: [] for name in names} for c in cases}
    first = {}
    launches = []
    cache = {c: Counter() for c in cases}
    for r in range(-warmups, rounds):
        elapsed = invoke(["/usr/bin/true"], "launch control", envelope=False)
        if r >= 0:
            launches.append(elapsed)
        order = list(cases)
        rng.shuffle(order)
        for case in order:
            pair = list(names)
            rng.shuffle(pair)
            for name in pair:
                label = (case, name)
                cmd = cases[case]
                if name == "blood_serve":
                    elapsed, size, data = exchange(server, cmd)
                else:
                    states = cache[case] if name == "rust" and r >= 0 else None
                    elapsed, size, data = invoke(
                        names[name].argv(cmd), f"{name} {case}", states=states
                    )
                value = projection(case, name, cmd, data)
                if first.setdefault(label, value) != value:
                    raise Failed(f"{name} {case}: result changed during run")
                if r >= 0:
                    samples[case][name].append(elapsed)
                    payloads[case][name].append(size)

    sizes = {e.name: e.binary.stat().st_size for e in engines}
    report = {
        "scope": "warm indexes, whole CLI calls including stdout; Rust default auto",
        "caveat": (
            "Timing ratios compare user-visible operations, not identical work. "
            "Compare projections and payload sizes. Rust links/walk report edges, "
            "Rust search reports multiple kinds; Blood returns paths. "
            "No reindex, OCR, launch-cost subtraction or daemon memory included."
        ),
        "rust_no_result_cache": names["rust"].bypass,
        "rounds": rounds,
        "warmups": warmups,
        "seed": seed,
        "binary_bytes": sizes,
        "launch_control_true": summary(launches),
        "cases": {},
    }
    if len(engines) == 2:
        report["binary_ratio_rust_over_blood"] = round(
            sizes["rust"] / sizes["blood"], 3
        )
    if server:
        report["blood_serve_scope"] = (
            "Supplemental persistent session only. Excludes child startup, index load "
            "and warmup. Includes pipes and client JSON encode/decode. Ratios against "
            "Rust CLI include Rust process launch and are not engine speedups."
        )
    for case, series in samples.items():
        item = {
            name: {
                **summary(values),
                "median_stdout_bytes": statistics.median(payloads[case][name]),
            }
            for name, values in series.items()
        }
        item["rust"]["observed_runtime"] = dict(cache[case])
        if (
            names["rust"].bypass
            and cache[case]["daemon_bypass"] + cache[case]["direct_bypass"] != rounds
        ):
            raise Failed("Rust did not consistently report result-cache bypass")
        if "blood" in series:
            item["projection"] = compare(
                case, first[case, "rust"], first[case, "blood"]
            )
            item["paired_median_time_ratio_rust_over_blood"] = round(
                statistics.median(
                    a / b for a, b in zip(series["rust"], series["blood"])
                ),
                3,
            )
        if server:
            if first[case, "blood"] != first[case, "blood_serve"]:
                raise Failed(f"{case}: one-shot and persistent projections differ")
            item["paired_median_time_ratio_rust_cli_over_blood_serve"] = round(
                statistics.median(
                    a / b for a, b in zip(series["rust"], series["blood_serve"])
                ),
                3,
            )
        report["cases"][case] = item
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-vault", type=Path, required=True)
    parser.add_argument("--note", help="Linked Markdown entry point, relative to vault")
    parser.add_argument(
        "--pdf-note",
        metavar="PATH",
        nargs="?",
        const="auto",
        help="Add a one-page native PDF probe. Omit PATH for deterministic selection from the Rust index.",
    )
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--blood", type=Path, default=ROOT / "build/tao")
    parser.add_argument(
        "--index", type=Path, help="Existing Blood index, never built here"
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--baseline-only", action="store_true")
    mode.add_argument(
        "--warm", action="store_true", help="Also measure persistent Blood serve"
    )
    parser.add_argument(
        "--rust-no-result-cache",
        action="store_true",
        help="Secondary run only. Require Rust result-cache bypass on every measured request.",
    )
    parser.add_argument("--rounds", type=int, default=21)
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--seed", type=int, default=1701)
    args = parser.parse_args()
    if args.warmups < 1 or args.rounds < 1:
        parser.error("Use positive warmups and rounds")
    vault = args.live_vault.resolve()
    if not (vault / ".tao/index.sqlite").is_file():
        parser.error("A pre-indexed live vault with its own Rust index is required")
    engines = [
        Engine("rust", args.rust.resolve(), vault, bypass=args.rust_no_result_cache)
    ]
    if not args.baseline_only:
        if not args.index or not args.index.exists():
            parser.error("Specify --index with an existing Blood index")
        engines.append(
            Engine("blood", args.blood.resolve(), vault, args.index.resolve())
        )
    cases = workloads(engines[0], args.note)
    if args.pdf_note is not None:
        cases["pdf"] = pdf_probe(vault, args.pdf_note)
    options = (engines, cases, args.rounds, args.warmups, args.seed)
    if args.warm:
        with serve(engines[1]) as server:
            report = run(*options, server=server)
    else:
        report = run(*options)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Failed as err:
        sys.exit(str(err))
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        IndexError,
        AttributeError,
        sqlite3.Error,
    ):
        sys.exit("Unexpected response or filesystem condition. No source data printed.")
