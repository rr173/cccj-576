"""Crash-recovery and compaction/concurrency tests.

These spawn real separate processes with ``python -I`` and signal them with
SIGKILL at various points, proving that:

* a batch whose result never returned is, after reopen, either entirely
  applied or entirely absent - never half applied;
* committed batches and review-point changes survive the kill;
* surviving review points still read every original frame afterwards;
* while one process is compacting, another process can complete a brand new
  batch and register a review point before compaction returns;
* after compaction the new batch is queryable and old review points still
  return their own volumes.
"""

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.archive_support import load_archive_module, du_bytes  # noqa: E402

archive = load_archive_module()
HELPER = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "archive_helper.py")
PYTHON = sys.executable


class ProcessTestBase(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="archive-crash-")
        self.root = os.path.join(self.tmp, "store")
        self.arc = archive.open_archive(self.root)

    def tearDown(self):
        self.arc.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_helper(self, *args, check=True, binary=False):
        return subprocess.run(
            [PYTHON, "-I", HELPER, *args],
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            capture_output=True, check=check,
            text=not binary)

    def start_helper(self, *args):
        return subprocess.Popen(
            [PYTHON, "-I", HELPER, *args],
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    @staticmethod
    def wait_for_line(proc, needle, timeout=30):
        deadline = time.monotonic() + timeout
        lines = []
        while time.monotonic() < deadline:
            line = proc.stdout.readline()
            if not line:
                break
            lines.append(line)
            if needle in line:
                return "".join(lines)
        raise AssertionError(
            "never saw %r; output was %r" % (needle, "".join(lines)))


class KillDuringCommitTests(ProcessTestBase):

    def _baseline(self):
        self.arc.commit("p", "v", "binary", {0: b"baseline-frame"})
        self.arc.register_review("baseline-review")

    def test_kill_during_large_frame_commit_is_atomic(self):
        self._baseline()
        # Many rounds, each killed at a different point of the write.
        for round_no in range(8):
            proc = self.start_helper(
                "slow-commit", self.root, "p", "w", "binary", "8")
            self.wait_for_line(proc, "ready")
            time.sleep(0.002 * round_no)  # spread kills across the write
            proc.send_signal(signal.SIGKILL)
            out, err = proc.communicate(timeout=30)
            self.assertEqual(proc.returncode, -signal.SIGKILL)

            # Reopen in a fresh archive handle: prior work must be intact and
            # the interrupted batch must be all-or-nothing.
            self.arc.close()
            self.arc = archive.open_archive(self.root)
            self.assertEqual(
                self.arc.read_frame("p", "v", 0), b"baseline-frame")
            self.assertEqual(
                self.arc.open_review("baseline-review")
                .read_frame("p", "v", 0), b"baseline-frame")
            if "p/w" in {vol.key for vol in self.arc.list_volumes()}:
                # If applied, the volume must be fully readable and its frame
                # exactly 8 MiB + header; partial files can never appear.
                data = self.arc.read_frame("p", "w", 0)
                self.assertEqual(len(data), 8 * 1024 * 1024 + 4)
            # No leftover tmp files may be visible; the next open/compact
            # must clean whatever the kill left.
            self.arc.compact()
            self.assertEqual(os.listdir(self.arc._tmp), [])

        # The archive still accepts commits and compaction after the storm.
        self.arc.commit("p", "w", "binary", {0: b"final"})
        self.assertEqual(self.arc.read_frame("p", "w", 0), b"final")
        self.arc.compact()
        self.assertEqual(
            self.arc.open_review("baseline-review")
            .read_frame("p", "v", 0), b"baseline-frame")

    def test_clean_commit_after_kill_keeps_monotonic_batch_ids(self):
        self._baseline()
        proc = self.start_helper(
            "slow-commit", self.root, "p", "w", "binary", "2")
        self.wait_for_line(proc, "ready")
        proc.send_signal(signal.SIGKILL)
        proc.communicate(timeout=30)

        self.arc.close()
        self.arc = archive.open_archive(self.root)
        before = self.arc._load_state()["next_batch"]
        bid = self.arc.commit("p", "z", "binary", {0: b"z-frame"})
        self.assertGreaterEqual(bid, before)
        self.assertEqual(self.arc.read_frame("p", "z", 0), b"z-frame")


class KillDuringCompactTests(ProcessTestBase):

    def _populate(self):
        # Build garbage that compaction will reclaim, plus pinned history.
        self.arc.commit("p", "v", "binary", {0: b"version-1"})
        self.arc.register_review("keep-v1")
        for i in range(2, 9):
            self.arc.commit("p", "v", "binary",
                            {0: ("version-%d" % i).encode()})
        self.arc.register_review("keep-v8")

    def test_kill_during_compaction_never_loses_live_objects(self):
        self._populate()
        live_before = set(self.arc._all_objects())
        for round_no in range(6):
            proc = self.start_helper("compact", self.root, "5")
            # The helper prints "phase verify" once the lock is released.
            self.wait_for_line(proc, "phase verify")
            time.sleep(0.01 * round_no)
            proc.send_signal(signal.SIGKILL)
            proc.communicate(timeout=30)
            self.assertEqual(proc.returncode, -signal.SIGKILL)

            self.arc.close()
            self.arc = archive.open_archive(self.root)
            # Every object that was live before still exists and verifies.
            for digest in live_before:
                path = self.arc._object_path(digest)
                self.assertTrue(os.path.exists(path), digest)
                self.assertEqual(archive._hash_file(path), digest)
            # Review points remain fully readable through the mayhem.
            self.assertEqual(
                self.arc.open_review("keep-v1")
                .read_frame("p", "v", 0), b"version-1")
            self.assertEqual(
                self.arc.open_review("keep-v8")
                .read_frame("p", "v", 0), b"version-8")

        # A final, uninterrupted compaction converges and reclaims garbage.
        result = self.arc.compact()
        self.assertEqual(result.live_objects, 2)
        self.assertEqual(
            self.arc.open_review("keep-v1")
            .read_frame("p", "v", 0), b"version-1")
        self.assertEqual(
            self.arc.open_review("keep-v8")
            .read_frame("p", "v", 0), b"version-8")
        self.assertEqual(self.arc.read_frame("p", "v", 0), b"version-8")


class ConcurrentCommitDuringCompactTests(ProcessTestBase):

    def test_commit_and_review_register_complete_while_compact_runs(self):
        # Pin some history, then create reclaimable garbage.
        self.arc.commit("p", "v", "binary", {0: b"v1"})
        self.arc.register_review("old-review")
        for i in range(2, 6):
            self.arc.commit("p", "v", "binary",
                            {0: ("v%d" % i).encode()})

        # Long handoff so the unlocked middle phase is wide open.
        compactor = self.start_helper("compact", self.root, "8")
        self.wait_for_line(compactor, "phase verify")

        # A different process performs a whole new batch and registers a
        # review point while compaction has no lock.
        runner = self.run_helper(
            "commit", self.root, "new-station", "new-tape", "compact",
            "concurrent-frame")
        self.assertIn("committed", runner.stdout)
        self.run_helper("review", self.root, "register", "concurrent-review")

        out, err = compactor.communicate(timeout=60)
        self.assertEqual(compactor.returncode, 0, err)

        # After compaction returns: the new batch is queryable, the new
        # review point reads it, and the old review point still reads v1.
        self.arc.close()
        self.arc = archive.open_archive(self.root)
        self.assertEqual(
            self.arc.read_frame("new-station", "new-tape", 0),
            b"concurrent-frame")
        self.assertEqual(
            self.arc.open_review("concurrent-review")
            .read_frame("new-station", "new-tape", 0),
            b"concurrent-frame")
        self.assertEqual(
            self.arc.open_review("old-review").read_frame("p", "v", 0),
            b"v1")
        # Garbage really was reclaimed: only v1, current v5 and the new frame
        # survive.
        self.assertEqual(len(self.arc._all_objects()), 3)
        self.assertGreater(du_bytes(self.root), 0)

    def test_reader_process_reads_throughout_compaction(self):
        self.arc.commit("p", "v", "binary", {0: b"stable-frame"})
        self.arc.register_review("r")
        compactor = self.start_helper("compact", self.root, "3")
        self.wait_for_line(compactor, "phase verify")
        for _ in range(5):
            got = self.run_helper(
                "read", self.root, "p", "v", "0")
            self.assertEqual(got.stdout, "stable-frame")
        out, err = compactor.communicate(timeout=60)
        self.assertEqual(compactor.returncode, 0, err)


if __name__ == "__main__":
    unittest.main(verbosity=2)
