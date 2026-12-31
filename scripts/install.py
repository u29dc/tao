#!/usr/bin/env python3
"""Install a verified local build and optionally manage one macOS login agent."""

import argparse
import json
import os
import plistlib
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LABEL = "local.tao.watch"
DOMAIN = f"gui/{os.getuid()}"
SERVICE = f"{DOMAIN}/{LABEL}"
PLIST = Path.home() / "Library/LaunchAgents" / f"{LABEL}.plist"


def require(test, msg):
    if not test:
        raise SystemExit(msg)


def run(*args):
    return subprocess.check_output(args, text=True, timeout=60).strip()


def check_directory(path):
    path.mkdir(exist_ok=True, parents=True, mode=0o700)
    st = path.lstat()
    require(
        not path.is_symlink() and st.st_uid == os.getuid() and not (st.st_mode & 0o022),
        f"Unsafe installation directory: {path}",
    )


def install_file(target, data, mode):
    check_directory(target.parent)
    require(not target.is_symlink(), "Refusing to overwrite a symlink")
    if target.exists():
        st = target.stat()
        require(target.is_file() and st.st_uid == os.getuid(), "Unsafe existing file")
        # Avoid disturbing a running, approved watcher during a core upgrade.
        if (
            st.st_mode & 0o7777 == mode
            and st.st_size == len(data)
            and target.read_bytes() == data
        ):
            return
    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as tmp:
        tmp.write(data)
        os.fchmod(tmp.fileno(), mode)
    try:
        os.replace(tmp.name, target)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def preflight(cli, vault, index):
    data = json.loads(
        run(cli, "--vault-root", vault, "--index", index, "vault", "preflight")
    )
    require(
        data["ok"] and data["data"]["current"], "Reconcile the source snapshot first"
    )


def loaded():
    return (
        subprocess.run(
            ["launchctl", "print", SERVICE], capture_output=True, check=False
        ).returncode
        == 0
    )


def unload():
    if loaded():
        run("launchctl", "bootout", SERVICE)


def last_event(log):
    """Only read the end of a private log. Do not print untrusted output."""
    if not log.is_file() or log.is_symlink():
        return "waiting for initial scan"
    with log.open("rb") as f:
        f.seek(max(0, os.fstat(f.fileno()).st_size - 4096))
        lines = f.read(4096).splitlines()
    if not lines:
        return "waiting for startup, check macOS file access prompts"
    if lines[-1] == b"tao-watch: reconciliation complete":
        return "last scan completed"
    if b"failed" in lines[-1] or b"retry limit" in lines[-1]:
        return "last scan failed, inspect the private log"
    return "scan pending, inspect the private log"


def agent(home, start):
    check_directory(PLIST.parent)
    current = {
        "Label": LABEL,
        "ProgramArguments": [str(home / "tao"), "watch"],
        "KeepAlive": True,
        "ProcessType": "Background",
        "ThrottleInterval": 30,
        "Umask": 0o077,
        "StandardErrorPath": str(home / ".local/watch.log"),
    }
    if PLIST.exists():
        require(
            not PLIST.is_symlink() and plistlib.loads(PLIST.read_bytes()) == current,
            "Existing LaunchAgent is not owned by this installation",
        )
    else:
        require(not loaded(), "Refusing to replace an unrelated service")
    unload()
    if start:
        install_file(home / ".local/watch.log", b"", 0o600)
        install_file(PLIST, plistlib.dumps(current), 0o600)
        run("plutil", "-lint", PLIST)
        run("launchctl", "bootstrap", DOMAIN, PLIST)
        require(loaded(), "LaunchAgent did not load")
    elif PLIST.exists():
        PLIST.unlink()


def install(home, vault, index, replace):
    require(vault.is_dir() and "\n" not in str(vault), "Invalid vault")
    require(not home.is_relative_to(vault), "Keep the installation outside the vault")
    require(home != ROOT, "Use a separate installation directory")
    state = home / ".local"
    paths = [
        Path("tao"),
        Path("build/tao"),
        Path("build/tao-watch"),
        Path("build/tao-pages"),
    ]
    for path in paths:
        source = ROOT / path
        require(
            source.is_file() and not source.is_symlink() and os.access(source, os.X_OK),
            f"Build missing: {path}",
        )
        if path.parent.name == "build":
            run("codesign", "--verify", "--strict", source)
    preflight(ROOT / "tao", vault, index)
    check_directory(home)
    check_directory(state)
    require(
        not (state / "vault-root").exists()
        or (state / "vault-root").read_text() == f"{vault}\n",
        "Existing installation uses another root",
    )
    if (home / "tao").exists() and not (state / "installed").exists():
        require(replace, "Back up the previous executable and supply --replace")
    out = state / "vault.idx"
    if out.exists() and not index.samefile(out):
        preflight(ROOT / "tao", vault, out)
        require(
            out.read_bytes() == index.read_bytes(),
            "Installed state differs. Use the installed snapshot as --index to update binaries.",
        )
    if not out.exists():
        with (
            tempfile.NamedTemporaryFile(dir=state, delete=False) as temp,
            index.open("rb") as source,
        ):
            shutil.copyfileobj(source, temp)
        try:
            preflight(ROOT / "tao", vault, Path(temp.name))
            os.replace(temp.name, out)
        finally:
            Path(temp.name).unlink(missing_ok=True)
    install_file(state / "vault-root", f"{vault}\n".encode(), 0o600)
    for path in reversed(paths):
        install_file(home / path, (ROOT / path).read_bytes(), 0o755)
    preflight(home / "tao", vault, out)
    install_file(state / "installed", b"tao\n", 0o600)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["install", "watch", "unwatch", "status"])
    p.add_argument("--home", type=Path, default=Path.home() / ".tools/tao")
    p.add_argument("--vault-root", type=Path)
    p.add_argument("--index", type=Path)
    p.add_argument("--replace", action="store_true")
    args = p.parse_args()
    os.umask(0o077)
    home = args.home.resolve()
    if args.action == "install":
        require(args.vault_root and args.index, "Specify --vault-root and --index")
        install(
            home,
            args.vault_root.resolve(strict=True),
            args.index.resolve(strict=True),
            args.replace,
        )
    elif args.action == "status":
        if loaded():
            print(f"loaded, {last_event(home / '.local/watch.log')}")
        else:
            print("unloaded")
    else:
        require((home / ".local/installed").is_file(), "Install Tao first")
        agent(home, args.action == "watch")


if __name__ == "__main__":
    main()
