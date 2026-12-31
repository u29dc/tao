"""Measure clean release, check and dev build cycle in disposable source copies."""

import json
import os
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TAO = ROOT if (ROOT / ".git").exists() else ROOT.parent / "tao"
BLOOD = (ROOT / ".local/blood/.local/bin/blood").resolve(strict=True)


def measure(home, args):
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in (
            "CARGO_TARGET_DIR",
            "RUSTC_WRAPPER",
            "RUSTC_WORKSPACE_WRAPPER",
            "CARGO_BUILD_TARGET_DIR",
        )
    }
    with tempfile.TemporaryFile(dir=home) as f:
        start = time.monotonic_ns()
        with subprocess.Popen(
            args, cwd=home, env=env, stdout=f, stderr=subprocess.STDOUT
        ) as c:
            _, status, r = os.wait4(c.pid, 0)
            ns = time.monotonic_ns() - start
            c.returncode = os.waitstatus_to_exitcode(status)
        if c.returncode:
            f.seek(0)
            raise RuntimeError(f.read().decode(errors="replace")[-1500:])
    return {"ms": round(ns / 1e6, 3), "peak_mib": round(r.ru_maxrss / 2**20, 2)}


def extract(root, version):
    root.mkdir()
    if version == "rust":
        shutil.copytree(ROOT / "src", root / "src")
        for f in ["Cargo.lock", "Cargo.toml"]:
            shutil.copyfile(ROOT / f, root / f)
    else:
        ref = "ee5f043" if version == "old" else "f2001a7"
        data = subprocess.check_output(["git", "-C", TAO, "archive", ref])
        subprocess.run(["tar", "xf", "-", "-C", root], input=data, check=True)


def experiment(home, version):
    extract(home, version)
    if version == "blood":
        release = ["make", f"BLOOD={BLOOD}", "build/tao"]
        debug = [BLOOD, "build", "--dev", "-o", "build/tao-dev"]
        check = [BLOOD, "check", "--all-errors"]
        cli = home / "src/main.blood"
        about = "tao [--toon]"
        output = home / "build/tao"
        files = list((home / "src").glob("*.blood"))
    else:
        flags = ["--frozen", "--target-dir", home / "target"]
        if version == "old":
            flags += ["-p", "tao-cli"]
            cli = home / "crates/tao-cli/src/cli_impl/args.rs"
            about = "tao cli"
            files = [
                p
                for p in home.glob("crates/*/src/**/*.rs")
                if "tao-bench" not in p.parts
            ]
        else:
            cli = home / "src/help.txt"
            about = "tao [--toon]"
            files = list(home.glob("src/**/*.rs"))
        debug = ["cargo", "build", *flags]
        check = ["cargo", "check", *flags]
        release = [*debug, "--release"]
        output = home / "target/release/tao"
    src = cli.read_text()
    if about not in src:
        raise ValueError("missing help string")
    rows = {
        "source_files": len(files),
        "physical_lines": sum(len(f.read_bytes().splitlines()) for f in files),
    }
    rows["release"] = measure(home, release)
    rows["bytes"] = output.stat().st_size
    rows["dev"] = measure(home, debug)
    rows["check"] = measure(home, check)
    for phase, args in [("edit_check", check), ("edit_dev", debug)]:
        samples = []
        for i in range(3):
            cli.write_text(src.replace(about, about + f" {phase}{i}", 1))
            samples.append(measure(home, args)["ms"])
        rows[phase] = {"median_ms": statistics.median(samples), "samples": samples}
    return rows


if __name__ == "__main__":
    for version in ["old", "blood", "rust"]:
        with tempfile.TemporaryDirectory(dir=ROOT / ".local") as stage:
            print(
                json.dumps({version: experiment(Path(stage) / "src", version)}),
                flush=True,
            )
