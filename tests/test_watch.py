"""Native watcher tests run only against a private throwaway directory."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
WATCH = REPO / "build" / "tao-watch"
TAO = REPO / "tao"


@unittest.skipUnless(sys.platform == "darwin", "FSEvents is macOS-only")
class WatchTests(unittest.TestCase):
    def setUp(self):
        (REPO / ".local").mkdir(mode=0o700, exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=REPO / ".local")
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.root = self.home / "source $(ignored); directory"
        self.root.mkdir()
        self.index = self.home / "state with spaces.idx"
        self.log = self.home / "events"
        self.launcher = self.home / "literal launcher"
        self.launcher.write_text(
            f"#!{sys.executable}\n"
            "import sys, os, time, json\n"
            "from pathlib import Path\n"
            "out = Path(__file__).parent\n"
            "src = Path(sys.argv[2]) / 'copy.md'\n"
            "data = src.read_text() if src.exists() else None\n"
            "with (out / 'events').open('a') as stream:\n"
            "    print(json.dumps([os.getpid(), sys.argv[1:], data, os.getenv('TAO_WATCHED')]), file=stream)\n"
            "if (out / 'pause').exists(): time.sleep(30)\n"
            "if (out / 'busy').exists(): time.sleep(0.85)\n"
            "sys.exit(int((out / 'fail').exists()))\n"
        )
        self.launcher.chmod(0o700)
        self.err = (self.home / "errors").open("wb")
        self.addCleanup(self.err.close)

    def args(self, launcher=None, index=None):
        return [
            WATCH,
            "--launcher",
            launcher or self.launcher,
            "--vault-root",
            self.root,
            "--index",
            index or self.index,
            "--debounce-ms",
            "80",
            "--stable-ms",
            "160",
        ]

    def launch(self, *extra, launcher=None):
        self.proc = subprocess.Popen(
            self.args(launcher) + list(extra),
            stdout=subprocess.DEVNULL,
            stderr=self.err,
            cwd=self.home,
        )
        self.addCleanup(self.stop)
        self.until(lambda: "ready" in self.messages())

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
                self.fail("watcher failed to terminate within five seconds")

    def messages(self):
        return (self.home / "errors").read_text()

    def runs(self):
        if not self.log.exists():
            return []
        return [
            json.loads(s)
            for s in self.log.read_text().splitlines(keepends=True)
            if s.endswith("\n")
        ]

    def until(self, condition, seconds=6):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if condition():
                return
            if self.proc.poll() is not None:
                break
            time.sleep(0.03)
        self.fail(
            f"watch condition timed out, status {self.proc.poll()} {self.messages()}"
        )

    def test_real_launcher_create_rename_delete(self):
        self.launch(launcher=TAO)
        self.until(self.index.exists)

        def files():
            p = subprocess.run(
                [TAO, "--vault-root", self.root, "--index", self.index, "health"],
                capture_output=True,
                text=True,
                check=True,
                timeout=5,
                cwd=self.home,
            )
            return json.loads(p.stdout)["data"]["stats"]["files_total"]

        self.assertEqual(files(), 0)
        (self.root / "new.md").write_text("old")
        self.until(lambda: files() == 1)
        old = self.index.stat().st_ino
        (self.root / "new.md").rename(self.root / "renamed.md")
        self.until(lambda: self.index.stat().st_ino != old)
        (self.root / "renamed.md").unlink()
        self.until(lambda: files() == 0)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_argv_stability_coalescing_and_hup(self):
        self.launch()
        self.until(lambda: len(self.runs()) == 1)
        args = [
            "--vault-root",
            str(self.root),
            "--index",
            str(self.index),
            "vault",
            "reindex",
        ]
        self.assertEqual(self.runs()[0][1], args)
        doc = self.root / "copy.md"
        for n in range(15):
            doc.write_text(f"chunk {n}")
            time.sleep(0.045)
        doc.write_text("final")
        self.until(lambda: len(self.runs()) > 1)
        self.assertEqual([row[2] for row in self.runs()], [None, "final"])
        self.proc.send_signal(signal.SIGHUP)
        self.until(lambda: len(self.runs()) == 3)
        self.assertIn("full reconciliation queued", self.messages())
        self.stop()
        self.assertEqual(self.proc.returncode, 0)

    def test_exclusion_lock_and_unsafe_destinations(self):
        self.launch()
        self.until(lambda: len(self.runs()) == 1)
        private = self.root / ".tao"
        private.mkdir()
        (private / "ignored").write_text("private")
        time.sleep(0.6)
        self.assertEqual(len(self.runs()), 1)
        alias = self.home / "alias"
        alias.symlink_to(self.root)
        unsafe = self.home / "unsafe.idx"
        Path(str(unsafe) + ".watch.lock").symlink_to(self.launcher)
        for path, expected in [
            (unsafe, 77),
            (self.index, 75),
            (self.root / "x", 77),
            (alias / "x", 77),
        ]:
            p = subprocess.run(
                self.args(index=path), check=False, capture_output=True, timeout=3
            )
            self.assertEqual(p.returncode, expected)
        self.assertFalse((self.root / "x.watch.lock").exists())
        self.assertFalse((self.root / "x").exists())

    def test_periodic_reconciliation_recovers_without_a_notification(self):
        self.launch("--rescan-seconds", "1")
        self.until(lambda: len(self.runs()) >= 2)
        self.assertIn("full reconciliation queued", self.messages())

    def test_recovery_after_failed_reconciliation(self):
        fail = self.home / "fail"
        fail.touch()
        self.launch()
        self.until(lambda: "retry 1/3" in self.messages())
        fail.unlink()
        self.until(lambda: "reconciliation complete" in self.messages())
        self.assertEqual(len(self.runs()), 2)

    def test_final_retry_accepts_a_settled_empty_file(self):
        (self.home / "fail").touch()
        self.launch()
        self.until(lambda: "retry limit reached" in self.messages(), seconds=15)
        self.assertEqual([r[3] for r in self.runs()], ["1", "1", "1", "0"])

    def test_single_followup_while_busy(self):
        busy = self.home / "busy"
        busy.touch()
        self.launch()
        self.until(lambda: len(self.runs()) == 1)
        for n in range(20):
            (self.root / "copy.md").write_text(str(n))
        time.sleep(0.5)
        self.assertEqual(len(self.runs()), 1)
        busy.unlink()
        self.until(lambda: self.messages().count("reconciliation complete") == 2)
        time.sleep(0.4)
        self.assertEqual([r[2] for r in self.runs()], [None, "19"])

    def test_retry_timeout_and_stop_child(self):
        pause = self.home / "pause"
        pause.touch()
        self.launch("--timeout-seconds", "1")
        self.until(lambda: len(self.runs()) >= 2, 8)
        self.assertIn("retry 1/3", self.messages())
        self.stop()
        self.assertEqual(self.proc.returncode, 0)
        for pid, *_ in self.runs():
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def test_dropped_flags_and_overflow_queue_one_followup(self):
        # Inject the public callback flags in a fixture process with the child
        # marked busy. No fake-event hook is compiled into the deployed tool.
        probe = self.home / "drop.c"
        probe.write_text(
            '#define main watch_entry\n#include "watch.c"\n#undef main\n'
            "int main(void) {\n"
            '  strcpy(w.root, "/fixture"); w.child = 1;\n'
            "  char name[64]; char *paths[] = { name };\n"
            "  FSEventStreamEventFlags flags[] = {kFSEventStreamEventFlagKernelDropped,\n"
            "    kFSEventStreamEventFlagUserDropped, kFSEventStreamEventFlagMustScanSubDirs,\n"
            "    kFSEventStreamEventFlagEventIdsWrapped};\n"
            '  strcpy(name, "/fixture/.git/HEAD");\n'
            "  for (unsigned i = 0; i < 4; i++) {\n"
            "    w.pending = false; events(NULL, NULL, 1, paths, &flags[i], NULL);\n"
            "    if (!w.pending || w.count) return 1;\n"
            "  }\n"
            "  FSEventStreamEventFlags modify = kFSEventStreamEventFlagItemModified;\n"
            "  for (unsigned i = 0; i < 10000; i++) {\n"
            '    snprintf(name, sizeof(name), "/fixture/%u", i);\n'
            "    events(NULL, NULL, 1, paths, &modify, NULL);\n"
            "  }\n"
            "  return !(w.pending && w.overflow && w.count == PROBES);\n"
            "}\n"
        )
        binary = self.home / "drop"
        subprocess.run(
            [
                "xcrun",
                "clang",
                "-std=c11",
                "-I",
                REPO / "native",
                "-framework",
                "CoreServices",
                "-framework",
                "CoreFoundation",
                probe,
                "-o",
                binary,
            ],
            timeout=30,
            check=True,
        )
        subprocess.run([binary], check=True, timeout=5, capture_output=True)


@unittest.skipUnless(sys.platform == "darwin", "Uses macOS directory exchange")
class ReleaseTests(unittest.TestCase):
    """Exercise launch and rollback in disposable directories without launchd."""

    def setUp(self):
        (REPO / ".local").mkdir(mode=0o700, exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=REPO / ".local")
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name).resolve()
        self.release = self.work / "separate release"
        self.root = self.work / "vault test"
        self.root.mkdir()
        self.note = self.root / "one.md"
        self.note.write_text("sample")
        self.index = self.work / "candidate.idx"
        self.env = {"HOME": str(self.work), "PATH": os.defpath}
        self.flags = ["--vault-root", self.root, "--index", self.index]
        self.build()

    def call(self, *args, ok=True, env=None):
        p = subprocess.run(
            args,
            env=env or self.env,
            cwd=self.work,
            capture_output=True,
            check=False,
            timeout=30,
        )
        self.assertEqual(p.returncode == 0, ok, p.stderr)
        return p.stdout

    def build(self, *extra):
        self.call(
            TAO,
            *self.flags,
            "vault",
            "reindex",
            "--ocr-mode",
            "accurate",
            "--pdf-pages",
            "512",
            "--ocr-pages",
            "512",
            *extra,
        )

    def deploy(self, *extra, ok=True):
        self.call(
            sys.executable,
            "-B",
            REPO / "scripts/install.py",
            "install",
            "--home",
            self.release,
            *self.flags,
            *extra,
            ok=ok,
        )

    def test_global_overrides(self):
        env = {
            **self.env,
            "TAO_VAULT_ROOT": str(self.root),
            "TAO_INDEX": str(self.index),
            "TAO_BLOOD_INDEX": str(self.work / "unused.idx"),
            "TAO_PAGES": "/does/not/exist",
        }
        self.assertTrue(json.loads(self.call(TAO, "health", env=env))["ok"])
        env["TAO_INDEX"] = str(self.work / "invalid.idx")
        self.assertTrue(
            json.loads(self.call(TAO, "health", *self.flags, env=env))["ok"]
        )
        self.call(TAO, *self.flags, "health", "--index", self.index, env=env, ok=False)
        self.call(TAO, *self.flags, "health", "--vault-root", env=env, ok=False)

    def test_upgrade_restore_and_alternate_root(self):
        self.deploy()
        client = self.release / "tao"
        self.assertTrue(json.loads(self.call(client, "health"))["ok"])
        marker = self.release / ".local" / "previous"
        marker.write_text("old")
        other = self.work / "second"
        other.mkdir()
        self.call(client, "vault", "reindex", "--vault-root", other)
        self.assertEqual(len(list((self.release / ".local").glob("*.idx"))), 2)
        same = client.stat().st_ino
        self.deploy()
        self.assertEqual(client.stat().st_ino, same)
        self.deploy("--replace")
        self.assertFalse(marker.exists())
        self.verify_watcher(client)
        (saved,) = self.work.glob(".separate release.rollback-*")
        self.assertEqual((saved / ".local/previous").read_text(), "old")
        self.call(
            sys.executable,
            "-B",
            REPO / "scripts/install.py",
            "rollback",
            "--home",
            self.release,
            "--backup",
            saved,
        )
        self.assertEqual(marker.read_text(), "old")
        self.assertTrue(json.loads(self.call(client, "health"))["ok"])

    def verify_watcher(self, client):
        # Run only a foreground supervisor against the isolated copy. The test
        # never creates a LaunchAgent or changes the user's current installation.
        log = self.work / "foreground.log"
        with (
            log.open("wb") as err,
            subprocess.Popen(
                [client, "watch", "--stable-ms", "60", "--debounce-ms", "40"],
                stderr=err,
                stdout=subprocess.DEVNULL,
                cwd=self.work,
                env=self.env,
            ) as proc,
        ):

            def wait(count):
                deadline = time.monotonic() + 10
                while log.read_bytes().count(b"reconciliation complete") < count:
                    self.assertIsNone(proc.poll(), log.read_text())
                    self.assertLess(time.monotonic(), deadline, log.read_text())
                    time.sleep(0.04)

            try:
                wait(1)
                self.note.write_text("afterchange")
                wait(2)
                rows = json.loads(self.call(client, "search", "afterchange"))["data"][
                    "items"
                ]
                self.assertEqual([row["path"] for row in rows], ["one.md"])
                self.note.write_text("sample")
                wait(3)
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    raise

    def test_refuse_damaged_stale_and_preview_generations(self):
        self.deploy()
        before = (self.release / ".local/vault.idx").read_bytes()
        self.index.write_bytes(before[:-1] + bytes([before[-1] ^ 1]))
        self.deploy("--replace", ok=False)
        self.index.write_bytes(before)
        self.note.write_text("has changed")
        self.deploy("--replace", ok=False)
        self.call(
            TAO,
            *self.flags,
            "vault",
            "reindex",
            "--ocr-mode",
            "quick",
            "--pdf-pages",
            "512",
            "--ocr-pages",
            "512",
        )
        self.deploy("--replace", ok=False)
        self.assertEqual((self.release / ".local/vault.idx").read_bytes(), before)
        self.assertFalse(list(self.work.glob(".separate release.rollback-*")))


if __name__ == "__main__":
    unittest.main()
