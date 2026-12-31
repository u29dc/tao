#!/usr/bin/env -S uv run --python 3.15
"""Compare the Rust dump with a frozen Blood snapshot. No vault writes.

Missing/bad records exit 2. A comparison exits 1 for a difference, 0 for a
match on the selected checks. --skip-pdf retains the full inventory, including
incoming links from notes to PDFs, but skips evidence and edges sourced by PDFs.
--terms compares complete unmodified base dictionaries, before any overlays.
Reports contain counts only. Set --private .local/name.json for path deltas.
"""

import argparse
import json
import os
import stat
import struct
import subprocess
import sys
import zlib
from collections import Counter, defaultdict
from itertools import zip_longest
from pathlib import Path

from control import BLOOD

HERE = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(BLOOD / "scripts"))
import audit
import compare_pdfs as pdf
import parity
from parity import check

LIMIT = 128 * 1024**2
ISSUES = {"ambiguous", "unresolved", "bad_anchor", "pdf_reference"}


def dump(command):
    """Keep PDF text in memory for one record at a time, never in temp files."""
    with subprocess.Popen(
        [*command, "dump"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as child:
        try:
            while raw := child.stdout.readline(LIMIT + 1):
                check(len(raw) <= LIMIT)
                yield json.loads(raw)
            check(child.wait(timeout=30) == 0)
        finally:
            if child.poll() is None:
                child.kill()


def document(obj):
    if obj is None:
        return pdf.EMPTY
    native = obj["text"].split("\f")
    if not native[-1]:
        native.pop()
    ocr = obj["ocr"]
    check(isinstance(ocr, list) and isinstance(obj["links"], list))
    check(all(isinstance(x, str) for x in ocr + obj["links"]))
    check(len(native) <= 512 and len(ocr) <= 512 and type(obj["truncated"]) is bool)
    return pdf.Document(
        list(zip_longest(native, ocr, fillvalue="")),
        Counter(obj["links"]),
        obj["truncated"],
        True,
        sum(not x.strip() for x in native[: len(ocr)]),
    )


def compare(rows, paths, edges, snap, skip_pdf):
    names, out, incoming = [], set(), set()
    ids = {path: i for i, path in enumerate(sorted(paths))}
    diffs = defaultdict(list)
    counts_a, counts_b = Counter(), Counter()
    evidence_a = evidence_b = 0
    a, b, docs, text, scans = (Counter() for _ in range(5))
    for i, row in enumerate(rows):
        name = row["path"]
        check(isinstance(name, str) and name and (not names or names[-1] < name))
        names.append(name)
        for col, pairs in (("out", out), ("incoming", incoming)):
            prev = -1
            for j in row[col]:
                check(type(j) is int and j > prev)
                prev = j
                pairs.add((i, j) if col == "out" else (j, i))
        stamp = row["stamp"]
        check(len(stamp) == 4 and all(type(x) is int for x in stamp))
        if name not in ids:
            continue
        k = ids[name]
        old = struct.unpack_from("<4Q", snap.data, snap.offsets[7] + 32 * k)
        same = old == tuple(stamp)
        if not same:
            diffs["revision_changed"].append(name)
        if name in snap.rows:
            if skip_pdf:
                continue
            left, right = snap.read(name), document(row["pdf"])
            pdf.coverage(a, left)
            pdf.coverage(b, right)
            if same:
                pdf.matched(docs, text, scans, left, right)
                if (
                    left.pages != right.pages
                    or left.links != right.links
                    or left.truncated != right.truncated
                    or left.cached != right.cached
                ):
                    diffs["pdf_content_changed"].append(name)
        else:
            check(row["pdf"] is None)

        lines = audit.entry(snap.data, snap.offsets, snap.n, 6, k).splitlines()
        issues = Counter()
        for line in lines:
            item = json.loads(line)
            check(item["path"] == name)
            if item["status"] in ISSUES:
                issues[item["status"]] += 1
        theirs = Counter(x for x in row["issues"] if x in ISSUES)
        counts_a.update(issues)
        counts_b.update(theirs)
        if issues != theirs:
            diffs["issue_counts_changed"].append(name)
        evidence_a += len(lines)
        total = row["evidence_count"]
        check(type(total) is int and total >= 0)
        evidence_b += total
        if total != len(lines):
            diffs["evidence_counts_changed"].append(name)

    check(out == incoming)
    check(all(0 <= s < len(names) and 0 <= t < len(names) for s, t in out))

    def only(name):
        return not skip_pdf or not name.lower().endswith(".pdf")

    left = paths, {(s, t) for s, t in edges if only(s)}
    right = set(names), {(names[s], names[t]) for s, t in out if only(names[s])}
    report, changes = parity.compare(left, right)
    report["graph_exact"] = report.pop("exact_match")
    report["compared_sources"] = "non_pdf" if skip_pdf else "all"
    report["shared_source_evidence"] = {
        "blood": evidence_a,
        "rust": evidence_b,
        "blood_issues": counts_a,
        "rust_issues": counts_b,
    }
    report["changed_files"] = {
        key: len(diffs[key])
        for key in (
            "revision_changed",
            "evidence_counts_changed",
            "issue_counts_changed",
            "pdf_content_changed",
        )
    }
    if not skip_pdf:
        report["shared_pdfs"] = {
            "blood": a,
            "rust": b,
            "documents": docs,
            "page_text": pdf.report(text),
            "ocr_only": pdf.report(scans),
        }
    report["exact_match"] = report["graph_exact"] and not any(diffs.values())
    return report, {**changes, **diffs}, names


def write_private(path, diffs):
    folder = HERE / ".local"
    check(path.parent.resolve() == folder and path.name not in {"", ".", ".."})
    dfd = os.open(folder, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(dfd)
        check(
            stat.S_ISDIR(info.st_mode)
            and info.st_uid == os.getuid()
            and not info.st_mode & 0o077
        )
        fd = os.open(
            path.name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=dfd,
        )
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(diffs, f, indent=2)
    finally:
        os.close(dfd)


def blood_rows(data):
    check(data[:4] == b"TS02")
    (n,) = struct.unpack_from("<Q", data, 4)
    width = 4 if len(data) < 2**32 else 8
    offset = struct.Struct("<I" if width == 4 else "<Q").unpack_from
    start = 12 + (n + 1) * width
    check(offset(data, 12)[0] == start)
    for i in range(1, n + 1):
        (end,) = offset(data, 12 + i * width)
        check(start < end <= len(data))
        size, pos = audit.varint(data, start, end)
        check(0 < size < end - pos)
        yield data[pos : pos + size], data[pos + size : end]
        start = end
    check(start == len(data))


def rust_rows(data, files):
    magic, docs, n = struct.unpack_from("<4sII", data)
    check(magic == b"TRM1" and docs == files)
    blocks = (n + 15) // 16
    pos = 12 + (blocks + 1) * 8
    for i in range(blocks):
        offset, end = struct.unpack_from("<QQ", data, 12 + i * 8)
        check(pos == offset and pos < end <= len(data))
        for _ in range(min(16, n - i * 16)):
            size, pos = audit.varint(data, pos, end)
            check(0 < size < end - pos)
            word = data[pos : pos + size]
            pos += size
            size, pos = audit.varint(data, pos, end)
            check(0 < size <= end - pos)
            yield word, data[pos : pos + size]
            pos += size
        check(pos == end)
    check(pos == len(data) == struct.unpack_from("<Q", data, 12 + 8 * blocks)[0])


def postings(row, files):
    """Decode canonical TS02 gaps and weights independently of both readers."""
    doc = pos = 0
    result = {}
    while pos < len(row):
        tag = row[pos]
        pos += 1
        if tag < 144:
            rank, gap = divmod(tag, 16)
        elif tag < 216:
            rank, high = divmod(tag - 144, 8)
            gap = (high << 8) | row[pos]
            pos += 1
            check(gap >= 16)
        else:
            check(tag <= 224)
            rank = tag - 216
            gap, pos = audit.varint(row, pos, len(row))
            check(gap >= 2048)
        doc += gap
        check(doc < files and (not result or gap))
        result[doc] = rank or 16
    return result


def dictionary_diff(a, b, names, diffs):
    """Merge two sorted streams, expanding each identical posting list once."""
    a, b = iter(a), iter(b)
    x, y = next(a, None), next(b, None)
    prev = b""
    updated = set()
    stats = Counter(
        blood_terms=0,
        rust_terms=0,
        blood_postings=0,
        rust_postings=0,
        blood_only_terms=0,
        rust_only_terms=0,
        changed_terms=0,
        removed=0,
        added=0,
        rank_changed=0,
    )
    while x or y:
        key = min(row[0] for row in (x, y) if row)
        check(key > prev)
        prev = key
        left = right = b""
        if x and x[0] == key:
            left = x[1]
            stats["blood_terms"] += 1
            x = next(a, None)
        if y and y[0] == key:
            right = y[1]
            stats["rust_terms"] += 1
            y = next(b, None)
        lpost = postings(left, len(names))
        rpost = lpost if left == right else postings(right, len(names))
        stats["blood_postings"] += len(lpost)
        stats["rust_postings"] += len(rpost)
        if left == right:
            continue
        stats["blood_only_terms"] += not right
        stats["rust_only_terms"] += not left
        stats["changed_terms"] += bool(left and right)
        for i in lpost.keys() | rpost.keys():
            if lpost.get(i) != rpost.get(i):
                updated.add(names[i])
                stats[
                    "removed"
                    if i not in rpost
                    else "added"
                    if i not in lpost
                    else "rank_changed"
                ] += 1
    diffs["terms_changed"] = sorted(updated)
    return {**stats, "files_changed": len(updated), "exact_match": not updated}


def terms(command, snap, names, diffs):
    data = subprocess.run(
        [*command, "dump-terms"],
        check=True,
        stdout=subprocess.PIPE,
        stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=120,
    ).stdout
    return dictionary_diff(
        blood_rows(snap.data[snap.offsets[4] : snap.offsets[5]]),
        rust_rows(data, len(names)),
        names,
        diffs,
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--vault-root", type=Path, required=True)
    p.add_argument("--index", type=Path, required=True)
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--binary", type=Path, default=HERE / "target/release/tao")
    p.add_argument("--private", type=Path)
    group = p.add_mutually_exclusive_group()
    group.add_argument("--skip-pdf", action="store_true")
    group.add_argument("--terms", action="store_true")
    args = p.parse_args()
    root = args.vault_root.resolve(strict=True)
    command = [
        args.binary.resolve(strict=True),
        "--vault-root",
        root,
        "--index",
        args.index.resolve(strict=True),
    ]
    paths, edges = parity.blood(args.baseline, root)
    with pdf.snapshot(args.baseline) as snap:
        check(snap.root == str(root))
        report, diffs, names = compare(dump(command), paths, edges, snap, args.skip_pdf)
        if args.terms:
            check(set(names) == paths)
            report["terms"] = terms(command, snap, names, diffs)
            report["exact_match"] &= report["terms"]["exact_match"]
    if args.private:
        write_private(args.private, diffs)
    print(json.dumps(report, indent=2))
    return 0 if report["exact_match"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (
        TypeError,
        ValueError,
        KeyError,
        IndexError,
        OSError,
        RecursionError,
        struct.error,
        zlib.error,
        subprocess.SubprocessError,
        AttributeError,
    ):
        print(
            "Parity check failed. Verify snapshot revisions, dump format and scratch permissions.",
            file=sys.stderr,
        )
        sys.exit(2)
