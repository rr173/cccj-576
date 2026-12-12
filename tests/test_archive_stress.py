"""Multi-process stress: concurrent committers, reviewers and a compactor."""

import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.archive_support import load_archive_module  # noqa: E402

archive = load_archive_module()
HELPER = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "archive_helper.py")


class StressTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="archive-stress-")
        self.root = os.path.join(self.tmp, "store")
        self.arc = archive.open_archive(self.root)

    def tearDown(self):
        self.arc.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def helper(self, *args):
        return subprocess.run(
            [sys.executable, "-I", HELPER, *args],
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            capture_output=True, text=True, timeout=120)

    def test_mixed_workload_converges_consistently(self):
        # Seed history so compaction has something to do.
        self.arc.commit("p", "v", "binary", {0: b"seed"})
        self.arc.register_review("seed-review")
        for i in range(6):
            self.arc.commit("p", "v", "binary",
                            {0: ("gen-%d" % i).encode()})

        procs = []
        # Four independent committers, each owning a distinct volume so they
        # contend on the lock but never on each other's data.
        for c in range(4):
            procs.append(subprocess.Popen(
                [sys.executable, "-I", HELPER, "commit", self.root,
                 "station-%d" % c, "tape", "binary",
                 "msg-%d-a" % c, "msg-%d-b" % c],
                cwd=os.path.dirname(os.path.dirname(
                    os.path.abspath(__file__))),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        # One long compaction offering a wide unlocked window.
        compactor = subprocess.Popen(
            [sys.executable, "-I", HELPER, "compact", self.root, "3"],
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        # One reviewer registering mid-flight.
        procs.append(subprocess.Popen(
            [sys.executable, "-I", HELPER, "review", self.root,
             "register", "mid-review"],
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))

        deadline = time.time() + 60
        for p in procs:
            p.wait(timeout=max(1, deadline - time.time()))
            self.assertEqual(p.returncode, 0, p.stderr.read())
        compactor.wait(timeout=60)
        self.assertEqual(compactor.returncode, 0,
                         compactor.stderr.read())

        # Every committer's volume is fully present.
        for c in range(4):
            self.assertEqual(
                self.arc.list_frames("station-%d" % c, "tape"), [0, 1])
            self.assertEqual(
                self.arc.read_frame("station-%d" % c, "tape", 1),
                ("msg-%d-b" % c).encode())

        # Both review points read back their own generation.
        self.assertEqual(
            self.arc.open_review("seed-review").read_frame("p", "v", 0),
            b"seed")
        mid = self.arc.open_review("mid-review")
        self.assertIn(
            mid.read_frame("p", "v", 0),
            [("gen-%d" % i).encode() for i in range(6)])

        # Repeated compaction converges and never breaks snapshots.
        r1 = self.arc.compact()
        r2 = self.arc.compact()
        self.assertEqual((r2.removed, r2.bytes_freed), (0, 0))
        self.assertEqual(
            self.arc.open_review("seed-review").read_frame("p", "v", 0),
            b"seed")
        self.assertEqual(
            self.arc.open_review("mid-review").read_frame("p", "v", 0),
            mid.read_frame("p", "v", 0))


if __name__ == "__main__":
    unittest.main(verbosity=2)
