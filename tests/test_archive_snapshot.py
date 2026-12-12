"""Snapshot visibility and on-disk accounting edge cases."""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.archive_support import load_archive_module, du_bytes  # noqa: E402

archive = load_archive_module()


class OverlapVisibilityTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="archive-overlap-")
        self.root = os.path.join(self.tmp, "store")
        self.arc = archive.open_archive(self.root)

    def tearDown(self):
        self.arc.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_snapshot_never_shows_half_a_multi_volume_batch(self):
        # A batch touching three volumes; the snapshot can only see all or
        # none of them because registration serialises against commit.
        batch = [
            archive.FrameVolume("p", "v1", "binary", {0: b"1"}),
            archive.FrameVolume("p", "v2", "binary", {0: b"2"}),
            archive.FrameVolume("p", "v3", "binary", {0: b"3"}),
        ]
        self.arc.commit_many(batch)
        self.arc.register_review("snap")
        view = self.arc.open_review("snap")
        self.assertEqual(
            sorted(v.volume for v in view.list_volumes()),
            ["v1", "v2", "v3"])
        for name, payload in (("v1", b"1"), ("v2", b"2"), ("v3", b"3")):
            self.assertEqual(view.read_frame("p", name, 0), payload)

        # A later overlapping batch replaces v2 and adds v4; the old snapshot
        # is unaffected and still presents its original, complete state.
        self.arc.commit_many([
            archive.FrameVolume("p", "v2", "compact", {0: b"2-new"}),
            archive.FrameVolume("p", "v4", "binary", {0: b"4"}),
        ])
        old = self.arc.open_review("snap")
        self.assertEqual(old.read_frame("p", "v2", 0), b"2")
        with self.assertRaises(archive.VolumeNotFound):
            old.list_frames("p", "v4")
        current_keys = sorted(v.volume for v in self.arc.list_volumes())
        self.assertEqual(current_keys, ["v1", "v2", "v3", "v4"])
        self.assertEqual(self.arc.read_frame("p", "v2", 0), b"2-new")

    def test_revoke_is_durable_and_reports_not_found(self):
        self.arc.commit("p", "v", "binary", {0: b"x"})
        self.arc.register_review("temp")
        self.arc.revoke_review("temp")
        # Reopen: revocation survived, name is free, lookup is explicit.
        self.arc.close()
        self.arc = archive.open_archive(self.root)
        with self.assertRaises(archive.ReviewNotFound):
            self.arc.open_review("temp")
        self.assertEqual(
            [r.name for r in self.arc.list_reviews()], [])
        self.arc.register_review("temp")
        self.assertEqual(
            self.arc.open_review("temp").read_frame("p", "v", 0), b"x")

    def test_block_accounting_matches_system_du(self):
        for i in range(3):
            self.arc.commit(
                "p", "v", "binary",
                {0: os.urandom(1024 * 1024 * (i + 1))})
        self.arc.register_review("r")
        self.arc.compact()
        mine = archive.allocated_bytes(self.root)
        self.assertEqual(mine, du_bytes(self.root))
        try:
            out = subprocess.run(
                ["du", "-s", "--block-size=1", self.root],
                check=True, capture_output=True, text=True)
        except (OSError, subprocess.CalledProcessError):
            self.skipTest("system du unavailable")
        system_du = int(out.stdout.split()[0])
        # du counts the same allocated blocks; allow only directory rounding
        # differences well below one frame's worth.
        self.assertLess(abs(system_du - mine), 1024 * 1024)

    def test_review_holds_objects_that_compaction_would_otherwise_drop(self):
        self.arc.commit("p", "v", "binary", {0: b"first"})
        self.arc.register_review("r1")
        for i in range(4):
            self.arc.commit("p", "v", "binary",
                            {0: ("n%d" % i).encode()})
        before = len(self.arc._all_objects())
        self.arc.compact()
        after = len(self.arc._all_objects())
        self.assertEqual(before, 5)
        # r1's frame plus the current frame: nothing in between survives.
        self.assertEqual(after, 2)
        self.assertEqual(
            self.arc.open_review("r1").read_frame("p", "v", 0), b"first")
        self.assertEqual(
            self.arc.read_frame("p", "v", 0), b"n3")


if __name__ == "__main__":
    unittest.main(verbosity=2)
