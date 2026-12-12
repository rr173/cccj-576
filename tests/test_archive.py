"""Functional tests for thriftpy2.archive (runs under unittest or pytest)."""

import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.archive_support import load_archive_module, du_bytes

archive = load_archive_module()


class ArchiveTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="archive-test-")
        self.root = os.path.join(self.tmp, "store")
        self.arc = archive.open_archive(self.root)

    def tearDown(self):
        self.arc.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def reopen(self):
        self.arc.close()
        self.arc = archive.open_archive(self.root)
        return self.arc


class CommitReadTests(ArchiveTestBase):

    def test_commit_and_read_back_byte_exact(self):
        frame0 = b"\x00\x00\x00\x03abc"
        frame1 = b"\x00\x00\x00\x06xyzxyz"
        bid = self.arc.commit(
            "station-1", "tape-7", "binary", {0: frame0, 2: frame1})
        self.assertEqual(bid, 1)
        self.assertEqual(self.arc.list_frames("station-1", "tape-7"),
                         [0, 2])
        self.assertEqual(
            self.arc.volume_protocol("station-1", "tape-7"), "binary")
        self.assertEqual(
            self.arc.read_frame("station-1", "tape-7", 0), frame0)
        self.assertEqual(
            self.arc.read_frame("station-1", "tape-7", 2), frame1)

    def test_same_volume_name_is_scoped_by_collection_point(self):
        f1, f2 = b"point-a-frame", b"point-b-frame"
        self.arc.commit("point-a", "common", "compact", {0: f1})
        self.arc.commit("point-b", "common", "compact", {0: f2})
        self.assertEqual(self.arc.read_frame("point-a", "common", 0), f1)
        self.assertEqual(self.arc.read_frame("point-b", "common", 0), f2)
        names = sorted((v.point, v.volume) for v in self.arc.list_volumes())
        self.assertEqual(names, [("point-a", "common"),
                                 ("point-b", "common")])

    def test_replacement_is_full_and_sequence_numbers_are_owned_per_volume(self):
        self.arc.commit("p", "v", "binary", {0: b"old-0", 5: b"old-5"})
        # Another volume may reuse the same sequence numbers.
        self.arc.commit("p", "w", "binary", {0: b"w-0"})
        bid = self.arc.commit("p", "v", "compact", {9: b"new-9"})
        self.assertEqual(bid, 3)
        self.assertEqual(self.arc.list_frames("p", "v"), [9])
        self.assertEqual(self.arc.volume_protocol("p", "v"), "compact")
        with self.assertRaises(archive.FrameNotFound):
            self.arc.read_frame("p", "v", 0)
        self.assertEqual(self.arc.read_frame("p", "v", 9), b"new-9")
        # The untouched volume keeps its own sequence space.
        self.assertEqual(self.arc.read_frame("p", "w", 0), b"w-0")

    def test_commit_many_is_atomic(self):
        with self.assertRaises(ValueError):
            self.arc.commit_many([
                archive.FrameVolume("p", "v1", "binary", {0: b"a"}),
                archive.FrameVolume("p", "v2", "binary", {}),
            ])
        self.assertEqual(self.arc.list_volumes(), [])

        bid = self.arc.commit_many([
            archive.FrameVolume("p", "v1", "binary", {0: b"a", 1: b"b"}),
            archive.FrameVolume("p", "v2", "compact",
                                [archive.FrameInput(3, b"c")]),
        ])
        self.assertEqual(bid, 1)
        self.assertEqual(self.arc.read_frame("p", "v1", 1), b"b")
        self.assertEqual(self.arc.read_frame("p", "v2", 3), b"c")

        with self.assertRaises(ValueError):
            self.arc.commit_many([
                archive.FrameVolume("p", "v1", "binary", {0: b"a"}),
                archive.FrameVolume("p", "v1", "binary", {1: b"b"}),
            ])

    def test_validation(self):
        with self.assertRaises(ValueError):
            self.arc.commit("p", "v", "json", {0: b"x"})
        with self.assertRaises(ValueError):
            self.arc.commit("../escape", "v", "binary", {0: b"x"})
        with self.assertRaises(ValueError):
            self.arc.commit("p", "v", "binary", {0: b""})
        with self.assertRaises(ValueError):
            self.arc.commit("p", "v", "binary", {-1: b"x"})
        self.arc.commit("p", "v", "binary", {0: b"x"})
        with self.assertRaises(archive.VolumeNotFound):
            self.arc.list_frames("p", "missing")
        with self.assertRaises(archive.FrameNotFound):
            self.arc.read_frame("p", "v", 42)
        # Failed validation must not have committed anything.
        self.assertEqual(self.arc.list_frames("p", "v"), [0])

    def test_identical_frames_are_stored_once(self):
        payload = b"shared-frame-bytes"
        self.arc.commit("p", "v1", "binary", {0: payload, 1: payload})
        self.arc.commit("p", "v2", "binary", {0: payload})
        objects = self.arc._all_objects()
        self.assertEqual(len(objects), 1)
        self.assertEqual(next(iter(objects)), archive._hash_bytes(payload))


class ReviewPointTests(ArchiveTestBase):

    def test_review_freezes_one_committed_state(self):
        self.arc.commit("p", "v", "binary", {0: b"v1"})
        self.arc.register_review("r1")
        self.arc.commit("p", "v", "binary", {0: b"v2"})

        view = self.arc.open_review("r1")
        self.assertEqual(view.read_frame("p", "v", 0), b"v1")
        self.assertEqual(view.list_frames("p", "v"), [0])
        self.assertEqual(view.volume_protocol("p", "v"), "binary")
        # Current state has moved on; the snapshot has not.
        self.assertEqual(self.arc.read_frame("p", "v", 0), b"v2")
        info = view.info()
        self.assertEqual(info.name, "r1")
        self.assertEqual(info.batch, 1)
        self.assertEqual(len(info.volumes), 1)

    def test_repeated_reads_are_consistent_and_survive_reopen(self):
        for i in range(3):
            self.arc.commit("p", "v", "binary", {0: ("v%d" % i).encode()})
            self.arc.register_review("r%d" % i)
        self.reopen()
        for i in range(3):
            view = self.arc.open_review("r%d" % i)
            for _ in range(3):
                self.assertEqual(view.read_frame("p", "v", 0),
                                 ("v%d" % i).encode())
        self.assertEqual(sorted(r.name for r in self.arc.list_reviews()),
                         ["r0", "r1", "r2"])

    def test_register_twice_and_revoke(self):
        self.arc.commit("p", "v", "binary", {0: b"x"})
        self.arc.register_review("r1")
        with self.assertRaises(archive.ReviewAlreadyExists):
            self.arc.register_review("r1")
        self.arc.revoke_review("r1")
        with self.assertRaises(archive.ReviewNotFound):
            self.arc.open_review("r1")
        with self.assertRaises(archive.ReviewNotFound):
            self.arc.revoke_review("r1")
        # The name is free again.
        self.arc.register_review("r1")
        self.assertEqual(
            self.arc.open_review("r1").read_frame("p", "v", 0), b"x")

    def test_snapshot_includes_all_volumes_of_that_state(self):
        self.arc.commit_many([
            archive.FrameVolume("a", "v", "binary", {0: b"1"}),
            archive.FrameVolume("b", "v", "compact", {0: b"2"}),
        ])
        self.arc.register_review("snap")
        self.arc.commit("a", "v", "binary", {0: b"1-new"})
        view = self.arc.open_review("snap")
        keys = sorted(vol.key for vol in view.list_volumes())
        self.assertEqual(keys, ["a/v", "b/v"])
        self.assertEqual(view.read_frame("a", "v", 0), b"1")
        self.assertEqual(view.read_frame("b", "v", 0), b"2")
        with self.assertRaises(archive.VolumeNotFound):
            view.list_frames("a", "gone")


class PersistenceTests(ArchiveTestBase):

    def test_state_survives_reopen(self):
        self.arc.commit("p", "v", "binary", {1: b"a", 4: b"b"})
        self.arc.register_review("r1")
        self.reopen()
        self.assertEqual(self.arc.read_frame("p", "v", 4), b"b")
        self.assertEqual(
            self.arc.open_review("r1").read_frame("p", "v", 1), b"a")
        self.assertEqual(self.arc.list_frames("p", "v"), [1, 4])

    def test_two_processes_open_same_archive(self):
        import subprocess
        import sys
        helper = os.path.join(os.path.dirname(__file__),
                              "archive_helper.py")
        env = dict(os.environ)
        subprocess.run(
            [sys.executable, "-I", helper, "commit", self.root,
             "other", "tape", "binary", "hello-frame"],
            check=True, env=env)
        self.assertEqual(
            self.arc.read_frame("other", "tape", 0), b"hello-frame")
        got = subprocess.run(
            [sys.executable, "-I", helper, "read", self.root,
             "other", "tape", "0"],
            check=True, capture_output=True, env=env)
        self.assertEqual(got.stdout, b"hello-frame")

    def test_concurrent_threads_serialise_without_lost_updates(self):
        errors = []

        def worker(i):
            try:
                self.arc.commit("p", "v%d" % i, "binary",
                                {0: ("frame-%d" % i).encode()})
            except Exception as exc:  # pragma: no cover - failure reporting
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(self.arc.list_volumes()), 12)
        for i in range(12):
            self.assertEqual(
                self.arc.read_frame("p", "v%d" % i, 0),
                ("frame-%d" % i).encode())


class CompactionTests(ArchiveTestBase):

    def test_compact_keeps_live_and_reviewed_frames(self):
        self.arc.commit("p", "v", "binary", {0: b"version-1"})
        self.arc.register_review("r1")
        for i in range(2, 5):
            self.arc.commit("p", "v", "binary",
                            {0: ("version-%d" % i).encode()})
        self.assertEqual(len(self.arc._all_objects()), 4)

        result = self.arc.compact()
        self.assertEqual(result.live_objects, 2)  # v1 (review) + v4 (current)
        self.assertEqual(result.removed, 2)
        self.assertEqual(len(self.arc._all_objects()), 2)
        self.assertEqual(
            self.arc.open_review("r1").read_frame("p", "v", 0),
            b"version-1")
        self.assertEqual(self.arc.read_frame("p", "v", 0), b"version-4")

        # Idempotent: a second run has nothing to reclaim.
        again = self.arc.compact()
        self.assertEqual((again.removed, again.bytes_freed), (0, 0))

    def test_compact_clears_orphan_tmp_files(self):
        orphan = os.path.join(self.arc._tmp, "dead-write.tmp")
        with open(orphan, "wb") as f:
            f.write(b"x" * 4096)
        self.arc.commit("p", "v", "binary", {0: b"keep"})
        self.arc.compact()
        self.assertEqual(os.listdir(self.arc._tmp), [])

    def test_du_is_block_based(self):
        self.arc.commit("p", "v", "binary", {0: b"small"})
        self.assertGreater(du_bytes(self.root), 0)
        self.assertEqual(
            du_bytes(self.root), archive.allocated_bytes(self.root))


if __name__ == "__main__":
    unittest.main(verbosity=2)
