"""Median process times. Touch a copy of the index stamp, never the real file."""

import argparse
import json
import os
import random
import statistics
import struct
import subprocess
import tempfile
import time
import zlib
from pathlib import Path

from compression import zstd
from control import BLOOD
from fixture import scale

HERE = Path(__file__).resolve().parents[1]


def stale_blood(data, n):
    buf = bytearray(data)
    stamp = struct.unpack_from("<Q", data, 8 + 7 * 8)[0]
    buf[stamp + n * 32 + 16] ^= 1
    return buf


def stale_rust(data, n):
    count = struct.unpack_from("<I", data, 8)[0]
    fields = [
        list(record)
        for record in struct.iter_unpack("<III", data[16 : 16 + 12 * count])
    ]
    begin = 16 + 12 * count + fields[0][0]
    end = begin + fields[1][0]
    raw = bytearray(zstd.decompress(data[begin:end]))
    cursor = 0
    for _ in range(n):
        cursor += struct.unpack_from("<I", raw, cursor)[0] + 36
    cursor += struct.unpack_from("<I", raw, cursor)[0] + 4
    raw[cursor + 16] ^= 1
    names = zstd.compress(raw)
    fields[1] = [len(names), len(raw), zlib.crc32(names)]
    table = b"".join(struct.pack("<III", *r) for r in fields)
    return (
        data[:12]
        + struct.pack("<I", zlib.crc32(table))
        + table
        + data[16 + 12 * count : begin]
        + names
        + data[end:]
    )


def command(bin_path, root, target):
    return [bin_path, "--vault-root", root, "--index", target]


def invoke(cmd, *args):
    start = time.perf_counter_ns()
    result = subprocess.check_output([*cmd, *args], timeout=120)
    elapsed = (time.perf_counter_ns() - start) / 1e6
    reply = json.loads(result)
    scale.check(reply["ok"], "CLI error")
    return elapsed, reply["data"]


def measure(root, blood, rust, work, rounds):
    os.environ["TAO_PAGES"] = str(BLOOD / "build/tao-pages")
    paths, edges = scale.parity.blood(blood, root)
    names = sorted(paths)
    ids = random.Random(1701).sample(
        [
            i
            for i, p in enumerate(names)
            if p.endswith(".md") and 512 <= (root / p).stat().st_size < 16000
        ],
        rounds,
    )
    bins = {
        "blood": BLOOD / "build/tao",
        "rust": HERE / "target/release/tao",
    }
    originals = {"blood": blood.read_bytes(), "rust": rust.read_bytes()}
    results = {
        "blood_sweep": [],
        "rust_sweep": [],
        "blood_invalidated": [],
        "rust_invalidated": [],
        "rust_event": [],
    }
    for name, binary in bins.items():
        target = work / f"{name}.idx"
        target.write_bytes(originals[name])
        cmd = command(binary, root, target)
        for _ in range(2):
            _, data = invoke(cmd, "vault", "reindex")
            scale.check(
                (name == "rust" and data["mode"] == "unchanged")
                or (name == "blood" and not data["rebuilt"]),
                "Vault changed, rebuild required",
            )
    for rep in range(21):
        for name in list(bins) if rep % 2 == 0 else list(bins)[::-1]:
            cmd = command(bins[name], root, work / f"{name}.idx")
            wall, data = invoke(cmd, "vault", "reindex")
            actual = data.get("edges", data.get("stats", {}).get("edges"))
            scale.check(actual == len(edges), "Wrong graph")
            results[name + "_sweep"].append(wall)
    for rep, n in enumerate(ids):
        for name in list(bins) if rep % 2 == 0 else list(bins)[::-1]:
            func = stale_blood if name == "blood" else stale_rust
            stale = func(originals[name], n)
            for key in ["invalidated", "event"] if name == "rust" else ["invalidated"]:
                target = work / f"{name}-{key}-{rep}.idx"
                target.write_bytes(stale)
                cmd = command(bins[name], root, target)
                args = (
                    ["reindex"]
                    if key == "invalidated"
                    else ["refresh", "--path", names[n]]
                )
                wall, data = invoke(cmd, "vault", *args)
                if name == "rust":
                    scale.check(
                        data["mode"] in {"delta", "event_delta"}, "Expected delta"
                    )
                    _, after = invoke(cmd, "vault", "reindex")
                    scale.check(
                        after["mode"] == "unchanged" and after["edges"] == len(edges),
                        "Edit not durable",
                    )
                    _, links = invoke(
                        cmd,
                        "graph",
                        "links",
                        "--direction",
                        "outgoing",
                        "--path",
                        names[n],
                        "--limit",
                        "10000",
                    )
                    scale.check(
                        {item["path"] for item in links["items"]}
                        == {t for p, t in edges if p == names[n]},
                        "Affected edges changed",
                    )
                else:
                    scale.check(
                        data["rebuilt"] and target.read_bytes() == originals[name],
                        "Control content changed",
                    )
                results[name + "_" + key].append(wall)
    return {
        k: {
            "median_ms": round(statistics.median(v), 3),
            "samples_ms": [round(t, 3) for t in v],
        }
        for k, v in results.items()
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--vault-root", type=Path, required=True)
    ap.add_argument("--baseline", type=Path, required=True)
    ap.add_argument("--index", type=Path, required=True)
    ap.add_argument("--rounds", type=int, default=5)
    a = ap.parse_args()
    with tempfile.TemporaryDirectory(dir=HERE / ".local") as folder:
        print(
            json.dumps(
                measure(
                    a.vault_root.resolve(), a.baseline, a.index, Path(folder), a.rounds
                ),
                indent=2,
            )
        )
