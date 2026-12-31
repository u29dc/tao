#!/usr/bin/env -S uv run --python 3.15
"""Audit a compacted Rust snapshot independently. Emit aggregate counts only."""

import argparse
import json
import struct
import sys
import zlib
from pathlib import Path

from compression import zstd

MAX_RAW = 384 << 20


def require(ok):
    if not ok:
        raise ValueError("invalid snapshot")


def frames(path):
    with path.open("rb") as source:
        magic, count, crc = struct.unpack("<8sII", source.read(16))
        require(magic == b"TAORS005" and 8 <= count <= 2048)
        directory = source.read(12 * count)
        require(len(directory) == 12 * count and zlib.crc32(directory) == crc)
        for length, size, expected in struct.iter_unpack("<III", directory):
            require(length <= MAX_RAW + MAX_RAW // 8 and size <= MAX_RAW)
            body = source.read(length)
            require(len(body) == length and zlib.crc32(body) == expected)
            decoder = zstd.ZstdDecompressor()
            decoded = decoder.decompress(body, max_length=size + 1)
            require(decoder.eof and len(decoded) == size and not decoder.unused_data)
            yield decoded
        require(not source.read(1))


def inventory(data, count):
    names = []
    pos = 0
    for _ in range(count):
        (size,) = struct.unpack_from("<I", data, pos)
        pos += 4
        path = data[pos : pos + size].decode()
        require(
            all(
                s not in {"", ".", "..", ".git", ".obsidian", ".tao"}
                for s in path.split("/")
            )
        )
        require(
            "\0" not in path
            and path != ".taoignore"
            and (not names or path > names[-1])
        )
        names.append(path)
        pos += size + 32
    require(pos == len(data))
    return names


def graph(data, count):
    words = iter(struct.iter_unpack("<I", data))
    for i in range(count):
        (length,) = next(words)
        require(length <= count)
        row = [(i + next(words)[0]) & 0xFFFFFFFF for _ in range(length)]
        require(row == sorted(set(row)) and (not row or row[-1] < count))
        yield row
    require(next(words, None) is None)


def verify(path):
    require(not Path(f"{path}.delta").exists() and not path.is_symlink())
    parts = frames(path)
    h = json.loads(next(parts))
    n = h["files"]
    require(0 <= n <= 2_000_000)
    paths = inventory(next(parts), n)
    edges = list(graph(next(parts), n))
    require(sum(map(len, edges)) == h["edges"])
    symbols = json.loads(next(parts))
    require(len(symbols) == n)
    terms = next(parts)
    require(terms[:4] in (b"TRS1", b"TRM1"))
    proof = json.loads(next(parts))
    require(len(proof) == n and len(json.loads(next(parts))) == n)
    mentions = 0
    for i, (links, hits, _) in enumerate(proof):
        mentions += len(hits)
        require(len(links) == len(hits) == symbols[i][2][0])
        require(
            sorted({hit["to"] for hit in hits if hit["to"] is not None}) == edges[i]
        )
    require(mentions == h["mentions"])
    del proof, symbols, edges
    refs = next(parts)
    require(len(refs) == n * 12)
    blocks = list(parts)
    distinct = set()
    cached = readable = 0
    for p, (tag, a, b) in zip(paths, struct.iter_unpack("<III", refs), strict=True):
        if not tag:
            require(a == b == 0)
            continue
        chunk = tag & 0x3FFFFFFF
        require(p.lower().endswith(".pdf") and 1 <= chunk <= len(blocks))
        data = blocks[chunk - 1]
        require(a < b <= len(data))
        doc = json.loads(data[a:b])
        require(tag & (1 << 30) and bool(tag & (1 << 31)) == bool(doc["ocr"]))
        require(len(doc["ocr"]) <= doc["text"].count("\f") <= h["pdf_pages"])
        cached += 1
        readable += bool(doc["text"].strip() or any(s.strip() for s in doc["ocr"]))
        distinct.add((chunk, a, b))
    require(cached == h["pdfs"] - h["unprocessed"] and readable == h["readable"])
    return {
        "files": n,
        "edges": h["edges"],
        "mentions": mentions,
        "cached": cached,
        "readable": readable,
        "distinct_pdf_rows": len(distinct),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", type=Path)
    try:
        print(json.dumps(verify(parser.parse_args().index)))
    except (
        OSError,
        ValueError,
        RuntimeError,
        KeyError,
        TypeError,
        IndexError,
        StopIteration,
        struct.error,
        zstd.ZstdError,
    ):
        sys.exit("Cannot verify snapshot. Use a compacted, undamaged TAORS005 file.")
