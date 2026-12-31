#!/usr/bin/env python3
"""Verify live snapshot structure, every recorded edge and coverage, privately."""

import argparse
import json
import mmap
import struct
import sys
import zlib
from collections import Counter
from pathlib import Path

if __package__:
    from . import parity
else:
    import parity


def entry(data, offsets, n, section, i):
    start = offsets[section]
    a, b = struct.unpack_from("<QQ", data, start + 8 * i)
    parity.check((n + 1) * 8 <= a <= b <= offsets[section + 1] - start)
    raw = data[start + a : start + b]
    if section == 8 and raw.startswith(b"\xff\x02"):
        parity.check(len(raw) == 10)
        (owner,) = struct.unpack_from("<Q", raw, 2)
        parity.check(owner < i)
        a, b = struct.unpack_from("<QQ", data, start + 8 * owner)
        parity.check((n + 1) * 8 <= a < b <= offsets[section + 1] - start)
        raw = data[start + a : start + b]
    if section not in {6, 8} or raw[:1] != b"\xff":
        return raw
    return inflate(raw)


def inflate(raw):
    parity.check(raw[:2] == b"\xff\x01" and len(raw) > 6)
    (expected,) = struct.unpack_from("<I", raw, 2)
    parity.check(len(raw) < expected <= 67108864)
    z = zlib.decompressobj()
    out = z.decompress(raw[6:], expected + 1)
    parity.check(
        len(out) == expected and z.eof and not z.unused_data and not z.unconsumed_tail
    )
    return out


def metadata(blob):
    # Each column is a separate frame. Check all of them even if the
    # interactive session never queries a particular metadata field.
    parity.check(blob[:4] in (b"MET1", b"MET2"))
    cursor = 4
    for _ in range(5):
        (length,) = struct.unpack_from("<Q", blob, cursor)
        cursor += 8
        parity.check(cursor + length <= len(blob))
        if blob[:4] == b"MET2":
            parity.check(length > 0)
            if blob[cursor]:
                inflate(blob[cursor : cursor + length])
        cursor += length
    parity.check(cursor == len(blob))


def varint(blob, at, end):
    value = 0
    for shift in range(0, 64, 7):
        parity.check(at < end)
        byte = blob[at]
        at += 1
        value |= (byte & 127) << shift
        if byte < 128:
            parity.check((not shift or byte) and value < 1 << 64)
            return value, at
    raise ValueError("Invalid varint")


def dictionary(blob, files):
    # Decode every posting, including rare terms that query samples miss.
    legacy = blob[:4] == b"TS01"
    parity.check(legacy or blob[:4] == b"TS02")
    (terms,) = struct.unpack_from("<Q", blob, 4)
    field = struct.Struct("<Q" if legacy or len(blob) >= 1 << 32 else "<I")
    start = 12 + field.size * (terms + 1)
    parity.check(start <= len(blob) and field.unpack_from(blob, 12)[0] == start)
    previous = b""
    hits = 0
    for i in range(1, terms + 1):
        (end,) = field.unpack_from(blob, 12 + field.size * i)
        parity.check(start < end <= len(blob))
        size, at = varint(blob, start, end)
        parity.check(0 < size < end - at)
        term = blob[at : at + size]
        parity.check(term > previous)
        previous = term
        at += size
        doc = 0
        first = True
        while at < end:
            if legacy:
                gap, at = varint(blob, at, end)
                parity.check(at < end and (1 <= blob[at] <= 8 or blob[at] == 16))
                at += 1
            else:
                tag = blob[at]
                at += 1
                if tag < 144:
                    gap = tag & 15
                elif tag < 216:
                    parity.check(at < end)
                    gap = ((tag & 7) << 8) | blob[at]
                    at += 1
                    parity.check(gap >= 16)
                else:
                    parity.check(tag <= 224)
                    gap, at = varint(blob, at, end)
                    parity.check(gap >= 2048)
            doc += gap
            parity.check(doc < files and (first or gap > 0))
            first = False
            hits += 1
        start = end
    parity.check(start == len(blob))
    return terms, hits


def audit(vault, index):
    paths, edges = parity.blood(index, vault)
    counts = Counter()
    seen = set()
    with (
        index.open("rb") as f,
        mmap.mmap(f.fileno(), length=0, access=mmap.ACCESS_READ) as data,
    ):
        offsets = struct.unpack_from("<10Q", data, 8)
        n = struct.unpack_from("<Q", data, 88)[0]
        parity.check(n == len(paths))
        metadata(data[offsets[3] : offsets[4]])
        counts["terms"], counts["postings"] = dictionary(
            data[offsets[4] : offsets[5]], n
        )

        for i, name in enumerate(sorted(paths)):
            parity.check(entry(data, offsets, n, 1, i).decode() == name)
            for line in entry(data, offsets, n, 6, i).splitlines():
                row = json.loads(line)
                parity.check(row["path"] == name)
                status = row["status"]
                counts[status] += 1
                if status in {"resolved", "bad_anchor"}:
                    pair = name, row["destination"]
                    parity.check(pair in edges)
                    seen.add(pair)
                else:
                    parity.check(not row["destination"])
            pdf = entry(data, offsets, n, 8, i)
            if not pdf:
                continue
            obj = json.loads(pdf)
            parity.check(name.lower().endswith(".pdf"))
            counts["pdf_cached"] += 1
            pages = obj["ocr"]
            native = obj["text"].split("\f")
            if native[-1] == "":
                native.pop()
            attempted = sum(not page.strip() for page in native[: len(pages)])
            remaining = sum(not page.strip() for page in native[len(pages) :])
            recognized = sum(bool(page.strip()) for page in pages)
            counts["pdf_pages_in_window"] += len(native)
            counts["pdf_pages_with_native_text"] += len(native) - attempted - remaining
            supplemental = sum(
                bool(a.strip() and b.strip()) for a, b in zip(native, pages)
            )
            counts["pdf_supplemental_ocr_pages"] += supplemental
            counts["pdf_ocr_attempts"] += attempted + supplemental
            counts["pdf_ocr_pages_with_text"] += recognized
            counts["pdf_pages_beyond_ocr_limit"] += remaining
            if obj["text"].strip():
                counts["pdf_native_text"] += 1
                counts["pdf_mixed_with_ocr"] += recognized > 0
            else:
                counts[
                    "pdf_scans_with_some_text"
                    if recognized
                    else "pdf_scans_without_text"
                ] += 1
                counts["pdf_scans_beyond_ocr_limit"] += remaining > 0
            counts["pdf_truncated"] += obj["truncated"]
    parity.check(seen == edges)
    return {
        "files": len(paths),
        "edges_with_evidence": len(seen),
        "counts": dict(sorted(counts.items())),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-vault", type=Path, required=True)
    parser.add_argument("--index", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(audit(args.live_vault.resolve(), args.index), indent=2))
    except (ValueError, KeyError, OSError, TypeError, struct.error, zlib.error):
        sys.exit("Snapshot verification failed. No source data printed.")
