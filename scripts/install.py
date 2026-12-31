#!/usr/bin/env -S uv run --python 3.15
"""Deploy a prebuilt accurate snapshot on macOS, retaining the previous release.

install requires --replace to change an existing installation. It pauses and
resumes only an already-loaded matching LaunchAgent. rollback --backup PATH
exchanges entire installations again. Neither command edits the source vault.
"""

import argparse
import ctypes
import fcntl
import filecmp
import json
import os
import plistlib
import shutil
import stat
import struct
import subprocess
import tempfile
import time
import zlib
from contextlib import ExitStack, contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HOME = Path.home() / ".tools/tao"
LABEL = "local.tao.watch"
DOMAIN = f"gui/{os.getuid()}"
SERVICE = f"{DOMAIN}/{LABEL}"
PLIST = Path.home() / "Library/LaunchAgents" / f"{LABEL}.plist"
FILES = ("tao", "build/tao", "build/tao-pages", "build/tao-watch")
STATE = Path(".local")
INDEX = STATE / "vault.idx"
LAUNCHCTL = "/bin/launchctl"


def require(ok, why):
    if not ok:
        raise SystemExit(why)


def safe(p, *, directory=False):
    st = p.lstat()
    kind = (
        stat.S_ISDIR(st.st_mode)
        if directory
        else stat.S_ISREG(st.st_mode) and st.st_nlink == 1
    )
    require(
        kind and st.st_uid == os.getuid() and not st.st_mode & 0o022,
        f"Unsafe path: {p}",
    )
    return p


def write(path, data, mode=0o600):
    with path.open("xb") as f:
        f.write(data)
        os.fchmod(f.fileno(), mode)
        f.flush()
        os.fsync(f.fileno())


def validate_tree(release, vault=None):
    safe(release, directory=True)
    safe(release / "build", directory=True)
    for name in FILES:
        f = safe(release / name)
        require(os.access(f, os.X_OK), f"Not executable: {f}")
        if name.startswith("build/"):
            subprocess.run(
                ["/usr/bin/codesign", "--verify", "--strict", f], timeout=30, check=True
            )
    if vault is not None:
        state = safe(release / STATE, directory=True)
        require(not state.stat().st_mode & 0o077, "State directory must be private")
        require(
            safe(state / "installed").read_bytes() == b"tao\n",
            "Unrecognised installation",
        )
        require(
            safe(state / "vault-root").read_text() == f"{vault}\n", "Vault root differs"
        )
        safe(release / INDEX)
        if os.path.lexists(state / "watch.log"):
            safe(state / "watch.log")


def request(release, *args):
    env = {"PATH": os.defpath, "HOME": str(Path.home())}
    data = json.loads(
        subprocess.check_output([release / "tao", *args], env=env, timeout=60)
    )
    require(data.get("ok"), "Tao verification failed")
    return data["data"]


def verify_frames(index):
    # Preflight checks freshness. Check the checksum of *every* compressed
    # frame, including those a normal query would never touch.
    with index.open("rb") as f:
        magic, count, crc = struct.unpack("<8sII", f.read(16))
        require(magic == b"TAORS005" and 8 <= count <= 2048, "Unknown snapshot format")
        directory = f.read(12 * count)
        require(
            len(directory) == 12 * count and zlib.crc32(directory) == crc,
            "Damaged frame directory",
        )
        for remaining, _, expected in struct.iter_unpack("<III", directory):
            found = 0
            while remaining:
                chunk = f.read(min(remaining, 1 << 20))
                require(chunk, "Truncated frame")
                found = zlib.crc32(chunk, found)
                remaining -= len(chunk)
            require(found == expected, "Damaged snapshot frame")
        require(not f.read(1), "Unexpected trailing data")


def verify(release):
    health = request(release, "health")
    stats = health.get("stats", {})
    require(
        health.get("mode") == "accurate"
        and health.get("processor") == "local"
        and stats.get("pdf_page_limit") == stats.get("ocr_page_limit") == 512,
        "Require --pdf-pages 512 --ocr-pages 512 --ocr-mode accurate with a local page helper",
    )
    require(
        request(release, "vault", "preflight").get("current") is True,
        "Refresh the supplied snapshot first",
    )


def config(home):
    return {
        "Label": LABEL,
        "ProgramArguments": [str(home / "tao"), "watch"],
        "KeepAlive": True,
        "ProcessType": "Background",
        "ThrottleInterval": 30,
        "Umask": 0o077,
        "StandardErrorPath": str(home / ".local/watch.log"),
    }


def loaded():
    return (
        subprocess.run(
            [LAUNCHCTL, "print", SERVICE], check=False, capture_output=True, timeout=10
        ).returncode
        == 0
    )


def status(home):
    if not managed(home) or not loaded():
        return "unloaded"
    log = home / STATE / "watch.log"
    if log.is_file():
        with safe(log).open("rb") as f:
            f.seek(max(0, os.fstat(f.fileno()).st_size - 4096))
            lines = f.read(4096).splitlines()
        if lines and lines[-1] == b"tao-watch: reconciliation complete":
            return "loaded, last scan complete"
        if lines and (b"failed" in lines[-1] or b"retry limit" in lines[-1]):
            return "loaded, last scan failed"
    return "loaded, scan pending"


def managed(home):
    if not os.path.lexists(PLIST):
        return False
    return plistlib.loads(safe(PLIST).read_bytes()) == config(home)


def unload(home):
    state = subprocess.check_output(
        [LAUNCHCTL, "print", SERVICE], timeout=10, text=True
    )
    details = {line.strip() for line in state.splitlines()}
    require(
        managed(home)
        and f"program = {home / 'tao'}" in details
        and f"path = {PLIST}" in details,
        "Refusing to stop an unrelated service",
    )
    subprocess.run([LAUNCHCTL, "bootout", SERVICE], check=True, timeout=30)
    until = time.monotonic() + 10
    while loaded():
        require(time.monotonic() < until, "LaunchAgent did not stop")
        time.sleep(0.05)


def start(home, *, await_scan=False):
    log = home / STATE / "watch.log"
    if not os.path.lexists(log):
        write(log, b"")
    with safe(log).open("rb") as f:
        f.seek(0, os.SEEK_END)
        subprocess.run([LAUNCHCTL, "bootstrap", DOMAIN, PLIST], check=True, timeout=30)
        require(loaded(), "LaunchAgent failed to load")
        # launchd can accept a job that immediately exits. Require a signal from
        # this process, never a line left behind by a previous installation.
        expected = b"reconciliation complete" if await_scan else b"ready"
        until = time.monotonic() + (45 if await_scan else 10)
        while time.monotonic() < until:
            line = f.readline(1024)
            if line.rstrip() == b"tao-watch: " + expected:
                return
            require(b"retry limit" not in line, "Watcher failed to reconcile")
            if not line:
                time.sleep(0.1)
        raise SystemExit("Watcher failed its startup check")


def agent(home, activate):
    vault = Path(safe(home / ".local/vault-root").read_text().rstrip("\n"))
    validate_tree(home, vault)
    if activate:
        PLIST.parent.mkdir(exist_ok=True, mode=0o700)
    elif not PLIST.parent.exists():
        return
    safe(PLIST.parent, directory=True)
    if os.path.lexists(PLIST):
        require(managed(home), "Another installation owns this LaunchAgent")
    elif activate:
        require(not loaded(), "An unrelated service is active")
        write(PLIST, plistlib.dumps(config(home)))
    else:
        return
    if loaded():
        unload(home)
    if activate:
        start(home)
    else:
        PLIST.unlink()


@contextmanager
def locked(path):
    # bootout may return while a worker is still reaping its child.
    with path.open("rb") as f:
        deadline = time.monotonic() + 5
        while True:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                require(
                    time.monotonic() < deadline,
                    "Watcher or index writer is still active",
                )
                time.sleep(0.05)
        yield


def exchange(a, b, replace):
    # Darwin renamex_np swaps both directory entries atomically on one volume.
    # RENAME_EXCL protects a fresh install from racing a concurrent creation.
    rename = ctypes.CDLL(None, use_errno=True).renamex_np
    rename.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint)
    rename.restype = ctypes.c_int
    if rename(os.fsencode(a), os.fsencode(b), 0x02 if replace else 0x04):
        n = ctypes.get_errno()
        raise OSError(n, os.strerror(n))


def activate(home, candidate, *, rollback=False):
    replace = home.exists()
    if home == HOME and not managed(home):
        require(not loaded() and not os.path.lexists(PLIST), "Unrecognised LaunchAgent")
    restart = managed(home) and loaded()
    if restart:
        unload(home)
    changed = False
    try:
        with ExitStack() as locks:
            if replace:
                for name in (
                    "vault.idx.watch.lock",
                    ".vault.idx.lock",
                    "vault.idx.lock",
                ):
                    lock = home / STATE / name
                    if os.path.lexists(lock):
                        locks.enter_context(locked(safe(lock)))
            exchange(candidate, home, replace)
            changed = True
            if rollback:
                request(home, "health")
            else:
                verify(home)
        if restart:
            start(home, await_scan=not rollback)
    except BaseException:
        if changed:
            if restart and loaded():
                unload(home)
            exchange(home, candidate, replace)
        if restart and not loaded():
            start(home)
        raise
    if replace:
        print(f"Previous installation retained at {candidate}")


def install(home, vault, index, replace):
    require(vault.is_dir() and "\n" not in str(vault), "Invalid vault")
    require(
        not home.is_relative_to(vault) and not vault.is_relative_to(home),
        "Keep installation separate from vault",
    )
    require(not index.is_relative_to(vault), "Keep snapshots outside vault")
    validate_tree(ROOT)
    safe(index)
    if home.exists():
        validate_tree(home, vault)
        if not replace:
            for name in FILES:
                require(
                    filecmp.cmp(home / name, ROOT / name, shallow=False),
                    "Pass --replace to upgrade Tao",
                )
            for suffix in ("", ".delta"):
                a, b = Path(f"{home / INDEX}{suffix}"), Path(f"{index}{suffix}")
                if os.path.lexists(a) or os.path.lexists(b):
                    require(
                        a.is_file()
                        and b.is_file()
                        and filecmp.cmp(safe(a), safe(b), shallow=False),
                        "Pass --replace to change the installed index",
                    )
            verify_frames(home / INDEX)
            verify(home)
            return
    stage = Path(tempfile.mkdtemp(prefix=f".{home.name}.rollback-", dir=home.parent))
    try:
        (stage / "build").mkdir(mode=0o700)
        (stage / STATE).mkdir(mode=0o700)
        for name in FILES:
            write(stage / name, (ROOT / name).read_bytes(), 0o755)
        write(stage / STATE / "vault-root", f"{vault}\n".encode())
        write(stage / STATE / "installed", b"tao\n")
        write(stage / STATE / "watch.log", b"")
        # The Rust writer holds this same lock across publication of base and delta.
        lock = Path(f"{index}.lock")
        with ExitStack() as locks:
            if os.path.lexists(lock):
                locks.enter_context(locked(safe(lock)))
            for suffix in ("", ".delta"):
                src = Path(f"{index}{suffix}")
                if not suffix or os.path.lexists(src):
                    write(Path(f"{stage / INDEX}{suffix}"), safe(src).read_bytes())
        validate_tree(stage, vault)
        verify_frames(stage / INDEX)
        verify(stage)
    except BaseException:
        # Only discard a candidate that has never participated in a swap.
        shutil.rmtree(stage)
        raise
    activate(home, stage)


def rollback(home, backup):
    require(
        backup.parent == home.parent
        and backup.name.startswith(f".{home.name}.rollback-"),
        "Invalid backup",
    )
    vault = Path(safe(home / ".local/vault-root").read_text().rstrip("\n"))
    validate_tree(home, vault)
    validate_tree(backup, vault)
    request(backup, "health")
    activate(home, backup, rollback=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "action", choices=["install", "rollback", "watch", "unwatch", "status"]
    )
    p.add_argument("--home", type=Path, default=HOME)
    p.add_argument("--vault-root", type=Path)
    p.add_argument("--index", type=Path)
    p.add_argument("--replace", action="store_true")
    p.add_argument("--backup", type=Path)
    args = p.parse_args()
    os.umask(0o077)
    home = args.home.absolute()
    require(
        home == home.resolve() and home != ROOT and home.name,
        "Use a separate physical installation path",
    )
    if args.action == "status":
        print(status(home))
        return
    if args.action == "install":
        require(args.vault_root and args.index, "Specify --vault-root and --index")
        vault = args.vault_root.resolve(strict=True)
        require(not home.is_relative_to(vault), "Keep installation outside vault")
        home.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    safe(home.parent, directory=True)
    # Serialise upgrades without introducing a second persistent lock file.
    fd = os.open(home.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.action == "install":
            install(home, vault, args.index.absolute(), args.replace)
        elif args.action == "rollback":
            require(args.backup, "Specify --backup")
            rollback(home, args.backup.absolute())
        else:
            agent(home, args.action == "watch")
    finally:
        os.close(fd)


if __name__ == "__main__":
    main()
