#!/usr/bin/env python3
"""Compare private PDF caches from two Tao snapshots of one vault, offline.

Compare the same file revision and physical page number only. Count occurrence
overlap within each page, so tokens on another page cannot mask a loss. The
baseline is another extraction. Accuracy needs independent transcriptions.
"""

import argparse
import json
import mmap
import re
import struct
import sys
import unicodedata
import zlib
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from itertools import pairwise, zip_longest
from pathlib import Path

if __package__:
    from . import audit, parity
else:
    import audit
    import parity


@dataclass
class Document:
    pages: list
    links: Counter
    truncated: bool
    cached: bool
    attempts: int = 0

    def has_text(self):
        return any(a.strip() or b.strip() for a, b in self.pages)


EMPTY = Document([], Counter(), False, False)


class Snapshot:
    """Retain offsets and revisions, decoding only one document at a time."""

    def __init__(self, data):
        self.data = data
        parity.check(len(data) >= parity.HEADER and data[:8] in parity.MAGICS)
        self.offsets = at = struct.unpack_from("<10Q", data, 8)
        parity.check(at[0] == parity.HEADER and at[-1] == len(data))
        parity.check(all(a <= b for a, b in pairwise(at)))
        self.root = data[at[0] : at[1]].decode()
        self.n, _, _, _, _, _, self.limit, _, _, self.ocr, _ = struct.unpack_from(
            "<11Q", data, 88
        )
        parity.check(self.root and self.ocr <= self.limit <= 512)
        parity.check(at[8] - at[7] == (self.n + 1) * 32)
        for part in (1, 8):
            start, end = at[part : part + 2]
            parity.check(end - start >= (self.n + 1) * 8)
            parity.check(parity.U64.unpack_from(data, start)[0] == (self.n + 1) * 8)
            parity.check(
                parity.U64.unpack_from(data, start + self.n * 8)[0] == end - start
            )
        self.rows = {}
        last = ""
        for i in range(self.n):
            name = audit.entry(data, at, self.n, 1, i).decode()
            parity.check(last < name)
            last = name
            a, b = struct.unpack_from("<QQ", data, at[8] + i * 8)
            parity.check(a <= b <= at[9] - at[8] and b - a <= 67108864)
            if name.lower().endswith(".pdf"):
                stamp = at[7] + 32 * i
                self.rows[name] = (i, data[stamp : stamp + 32])
            else:
                parity.check(a == b)

    def read(self, name):
        i, _ = self.rows[name]
        raw = audit.entry(self.data, self.offsets, self.n, 8, i)
        if not raw:
            return EMPTY
        obj = json.loads(raw.decode())
        text, ocr, links, truncated = (
            obj[k] for k in ("text", "ocr", "links", "truncated")
        )
        parity.check(isinstance(text, str) and isinstance(truncated, bool))
        for strings in (ocr, links):
            parity.check(
                isinstance(strings, list) and all(isinstance(s, str) for s in strings)
            )
        parity.check(len(ocr) <= self.ocr and text.count("\f") <= self.limit)
        native = text.split("\f")
        if not native[-1]:
            native.pop()
        parity.check(len(native) <= self.limit)
        return Document(
            list(zip_longest(native, ocr, fillvalue="")),
            Counter(links),
            truncated,
            True,
            sum(not page.strip() for page in native[: len(ocr)]),
        )


@contextmanager
def snapshot(path):
    with (
        path.open("rb") as f,
        mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data,
    ):
        yield Snapshot(data)


def coverage(stats, doc):
    stats["documents"] += 1
    stats["cached"] += doc.cached
    stats["truncated"] += doc.truncated
    stats["documents_with_text"] += doc.has_text()
    stats["ocr_attempts_in_native_grid"] += doc.attempts
    stats["links"] += doc.links.total()
    native = ocr = 0
    for left, right in doc.pages:
        native += bool(left.strip())
        ocr += bool(right.strip())
        stats["pages_with_text"] += bool(left.strip() or right.strip())
    stats["pages"] += len(doc.pages)
    stats["native_text_pages"] += native
    stats["ocr_text_pages"] += ocr
    stats["documents_with_native_text"] += native > 0
    stats["documents_with_ocr"] += ocr > 0
    stats["ocr_only_documents"] += ocr > 0 and native == 0


TOKENS = re.compile(r"\w+")
NUMBERS = re.compile(r"[-+−]?\d+(?:[.,:/-]\d+)*")


def agreement(counts, before, after):
    if not before and not after:
        return
    counts["text_lost"] += bool(before and not after)
    counts["text_gained"] += bool(after and not before)
    counts["unchanged_nonblank"] += before == after
    counts["changed_nonblank"] += bool(before and after and before != after)
    a = unicodedata.normalize("NFKC", before).casefold()
    b = a if before == after else unicodedata.normalize("NFKC", after).casefold()
    for key, pattern in (("tokens", TOKENS), ("numbers", NUMBERS)):
        left = pattern.findall(a)
        right = left if a == b else pattern.findall(b)
        counts[key + "_before"] += len(left)
        counts[key + "_after"] += len(right)
        different = left != right
        counts[key + "_sequence_changed_pages"] += different
        counts[key + "_shared"] += (
            (Counter(left) & Counter(right)).total() if different else len(left)
        )


def matched(stats, text, scans, a, b):
    stats["same_revision"] += 1
    stats["documents_losing_all_text"] += a.has_text() and not b.has_text()
    stats["documents_gaining_text"] += b.has_text() and not a.has_text()
    stats["newly_truncated"] += b.truncated and not a.truncated
    stats["links_removed"] += (a.links - b.links).total()
    stats["links_added"] += (b.links - a.links).total()
    stats["page_count_changed"] += len(a.pages) != len(b.pages)
    for left, right in zip_longest(a.pages, b.pages, fillvalue=("", "")):
        x, y = (native.strip() or ocr.strip() for native, ocr in (left, right))
        agreement(text, x, y)
        agreement(scans, left[1].strip(), right[1].strip())
        stats["native_text_changed_pages"] += left[0].strip() != right[0].strip()


def report(counter):
    for name in ("text_lost", "text_gained", "unchanged_nonblank", "changed_nonblank"):
        counter.setdefault(name, 0)
    for key in ("tokens", "numbers"):
        for suffix in ("_before", "_after", "_shared", "_sequence_changed_pages"):
            counter.setdefault(key + suffix, 0)
        total = counter[key + "_before"]
        counter[key + "_retained_fraction"] = (
            round(counter[key + "_shared"] / total, 6) if total else None
        )
        after = counter[key + "_after"]
        counter[key + "_candidate_overlap_fraction"] = (
            round(counter[key + "_shared"] / after, 6) if after else None
        )
    return dict(counter)


def compare(baseline, candidate):
    with snapshot(baseline) as a, snapshot(candidate) as b:
        parity.check(a.root == b.root)
        before, after = (
            Counter(
                pdf_page_limit=s.limit,
                ocr_page_limit=s.ocr,
                documents=0,
                pages=0,
                documents_with_text=0,
                pages_with_text=0,
            )
            for s in (a, b)
        )
        stats = Counter(
            removed=len(a.rows.keys() - b.rows.keys()),
            added=len(b.rows.keys() - a.rows.keys()),
            changed_revision_excluded=0,
            same_revision=0,
            documents_losing_all_text=0,
            documents_gaining_text=0,
        )
        text, scans = Counter(), Counter()
        for name in sorted(a.rows.keys() | b.rows.keys()):
            if name in a.rows:
                left = a.read(name)
                coverage(before, left)
            if name in b.rows:
                right = b.read(name)
                coverage(after, right)
            if name in a.rows and name in b.rows:
                if a.rows[name][1] == b.rows[name][1]:
                    matched(stats, text, scans, left, right)
                else:
                    stats["changed_revision_excluded"] += 1
        return {
            "baseline": dict(before),
            "candidate": dict(after),
            "candidate_minus_baseline": {
                key: after[key] - before[key]
                for key in sorted(before.keys() | after.keys())
            },
            "documents": dict(stats),
            "same_revision_page_text": report(text),
            "same_revision_ocr_only": report(scans),
            "interpretation": (
                "Text uses native then OCR fallback. OCR-only compares recognition output "
                "separately. Token and number overlap use NFKC casefolded page-local multisets. "
                "Ground-truth accuracy needs independent transcriptions."
            ),
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(compare(args.baseline, args.candidate), indent=2))
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        RecursionError,
        OverflowError,
        struct.error,
        zlib.error,
    ):
        sys.exit("Cannot compare snapshots. Check format, records and root agreement.")
