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
        tmp = tempfile.TemporaryDirectory()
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
            "    print(json.dumps([os.getpid(), sys.argv[1:], data]), file=stream)\n"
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
        for pid, _, _ in self.runs():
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


if __name__ == "__main__":
    unittest.main()
