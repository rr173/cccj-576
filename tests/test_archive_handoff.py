"""Incremental handoff packages between archives (runs under unittest).

The sending station exports one review point relative to an earlier one; the
receiving station only has its own copy of the earlier point and a
forward-only byte stream.  Import must register a new, independent review
point with exactly the target's directory, protocols, frame numbers and
bytes - without connecting to the source archive and without disturbing the
archive's current volumes or existing review points.
"""

import hashlib
import io
import json
import os
import shutil
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.archive_support import load_archive_module  # noqa: E402

archive = load_archive_module()

MIB = 1024 * 1024
HEADER_END = len(archive.HANDOFF_MAGIC) + 2 + 2 + 8 + 32


def framed(body):
    """A complete standard Thrift framed message around ``body``."""
    return len(body).to_bytes(4, "big") + body


class ShortStream:
    """Forward-only stream that returns at most ``step`` bytes per read."""

    def __init__(self, data, step):
        self._data = memoryview(data)
        self._pos = 0
        self._step = step

    def read(self, size):
        size = min(size, self._step, len(self._data) - self._pos)
        chunk = bytes(self._data[self._pos:self._pos + size])
        self._pos += size
        return chunk


class HandoffTestBase(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="archive-handoff-")
        self.src = archive.open_archive(os.path.join(self.tmp, "src"))
        self.dst = archive.open_archive(os.path.join(self.tmp, "dst"))

    def tearDown(self):
        self.src.close()
        self.dst.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    @staticmethod
    def assert_review_matches(test, view, expected):
        """``expected`` maps (point, volume) -> (protocol, {seq: bytes})."""
        got = {(v.point, v.volume): (v.protocol, v.sequences)
               for v in view.list_volumes()}
        want = {key: (protocol, sorted(frames))
                for key, (protocol, frames) in expected.items()}
        test.assertEqual(got, want)
        for (point, volume), (_protocol, frames) in expected.items():
            for seq, data in frames.items():
                test.assertEqual(view.read_frame(point, volume, seq), data)


class RoundTripTests(HandoffTestBase):

    def test_new_review_matches_target_directory_protocol_and_bytes(self):
        base_big = framed(b"arg-big" + os.urandom(2 * MIB))
        base_small = framed(b"small-one")
        other = framed(b"other-point-frame")
        self.src.commit_many([
            archive.FrameVolume("station-1", "tape-7", "compact",
                                {0: base_big, 1: base_small}),
            archive.FrameVolume("station-2", "tape-7", "binary", {0: other}),
        ])
        self.src.register_review("base")

        target_big = framed(b"arg-big" + os.urandom(2 * MIB))
        new_point_frame = framed(os.urandom(1 * MIB))
        self.src.commit_many([
            archive.FrameVolume("station-1", "tape-7", "compact",
                                {0: target_big}),
            archive.FrameVolume("station-2", "tape-7", "binary",
                                {0: new_point_frame}),
        ])
        self.src.register_review("target")
        package = self.src.export_handoff("base", "target")

        self.dst.commit_many([
            archive.FrameVolume("station-1", "tape-7", "compact",
                                {0: base_big, 1: base_small}),
            archive.FrameVolume("station-2", "tape-7", "binary", {0: other}),
        ])
        self.dst.register_review("their-base")

        info = self.dst.import_handoff(package, "their-base", "correction-2")
        self.assertEqual(info.name, "correction-2")
        self.assertEqual(info.frames, 2)
        self.assertEqual(info.package_bytes, len(package))

        view = self.dst.open_review("correction-2")
        self.assert_review_matches(self, view, {
            ("station-1", "tape-7"): ("compact", {0: target_big}),
            ("station-2", "tape-7"): ("binary", {0: new_point_frame}),
        })
        # A frame the base has but the target deleted must not survive.
        with self.assertRaises(archive.FrameNotFound):
            view.read_frame("station-1", "tape-7", 1)

    def test_names_batches_and_frame_lengths_are_not_the_match_key(self):
        first = framed(b"alpha" + os.urandom(100))
        second = framed(b"beta" + os.urandom(100))
        self.src.commit("p", "v", "binary", {0: first, 1: second})
        self.src.register_review("base")
        self.src.commit("p", "v", "binary",
                        {0: framed(b"gamma" + os.urandom(100))})
        self.src.register_review("target")
        package = self.src.export_handoff("base", "target")

        # Same directory and bytes, but different local names and batch ids.
        self.dst.commit("p", "v", "binary", {0: b"unrelated"})
        self.dst.commit("p", "v", "binary", {0: first, 1: second})
        self.dst.register_review("local-name")
        self.dst.commit("p", "v", "binary", {0: first})
        self.dst.commit("p", "v", "binary", {0: first, 1: second})
        self.dst.register_review("local-name-2")
        info = self.dst.import_handoff(package, "local-name-2", "incoming")
        self.assertEqual(info.base, "local-name-2")
        self.assertEqual(
            self.dst.open_review("incoming").read_frame("p", "v", 0),
            self.src.open_review("target").read_frame("p", "v", 0))

    def test_base_with_same_names_and_lengths_but_different_bytes_rejected(self):
        base0 = framed(b"original" + os.urandom(200))
        base1 = framed(b"second" + os.urandom(50))
        self.src.commit("p", "v", "binary", {0: base0, 1: base1})
        self.src.register_review("base")
        self.src.commit("p", "v", "binary", {0: framed(b"new" + os.urandom(20))})
        self.src.register_review("target")
        package = self.src.export_handoff("base", "target")

        changed = bytearray(base0)
        changed[-1] ^= 0xFF
        self.assertEqual(len(bytes(changed)), len(base0))
        self.dst.commit("p", "v", "binary",
                        {0: bytes(changed), 1: base1})
        self.dst.register_review("looks-same")

        with self.assertRaises(archive.HandoffBaseMismatch):
            self.dst.import_handoff(package, "looks-same", "incoming")
        self.assertEqual([r.name for r in self.dst.list_reviews()],
                         ["looks-same"])
        self.assertEqual(len(self.dst._all_objects()), 2)

    def test_base_directory_must_match_exactly(self):
        first = framed(b"first" + os.urandom(64))
        second = framed(b"second" + os.urandom(64))
        self.src.commit("p", "v", "binary", {0: first, 1: second})
        self.src.register_review("base")
        self.src.commit("p", "v", "binary", {0: first})
        self.src.register_review("target")
        package = self.src.export_handoff("base", "target")

        cases = {
            "missing volume": [],
            "extra frame": [archive.FrameVolume("p", "v", "binary",
                                                {0: first, 1: second,
                                                 2: framed(b"x")})],
            "protocol": [archive.FrameVolume("p", "v", "compact",
                                             {0: first, 1: second})],
            "swapped": [archive.FrameVolume("p", "v", "binary",
                                            {0: second, 1: first})],
        }
        for label, volumes in cases.items():
            with self.subTest(label):
                fresh = archive.open_archive(
                    os.path.join(self.tmp, "case-" + label.replace(" ", "-")))
                try:
                    if volumes:
                        fresh.commit_many(volumes)
                    fresh.register_review("b")
                    with self.assertRaises(archive.HandoffBaseMismatch):
                        fresh.import_handoff(package, "b", "incoming")
                    self.assertEqual([r.name for r in fresh.list_reviews()],
                                     ["b"])
                finally:
                    fresh.close()


class StreamAndFailureTests(HandoffTestBase):

    def _prepare(self):
        base0 = framed(b"old" + os.urandom(4096))
        base1 = framed(b"small")
        self.src.commit_many([
            archive.FrameVolume("p", "v", "compact", {0: base0, 1: base1}),
            archive.FrameVolume("q", "v", "binary", {0: framed(b"q0")}),
        ])
        self.src.register_review("base")
        target0 = framed(b"old" + os.urandom(4096))
        self.src.commit_many([
            archive.FrameVolume("p", "v", "compact", {0: target0}),
            archive.FrameVolume("q", "v", "binary", {0: framed(b"q1")}),
        ])
        self.src.register_review("target")
        package = self.src.export_handoff("base", "target")
        return base0, base1, target0, package

    def _receiver(self, name="rx"):
        root = os.path.join(self.tmp, "recv-" + name)
        arc = archive.open_archive(root)
        self.addCleanup(arc.close)
        return arc

    def _seed(self, arc, base0, base1):
        arc.commit_many([
            archive.FrameVolume("p", "v", "compact", {0: base0, 1: base1}),
            archive.FrameVolume("q", "v", "binary", {0: framed(b"q0")}),
        ])
        arc.register_review("base")

    def test_short_reads_are_handled(self):
        base0, base1, target0, package = self._prepare()
        arc = self._receiver()
        self._seed(arc, base0, base1)
        for step in (1, 3, 7, 4096, len(package) // 2):
            name = "rx-%d" % step
            arc.import_handoff(ShortStream(package, step), "base", name)
            self.assertEqual(
                arc.open_review(name).read_frame("p", "v", 0), target0)

    def test_truncation_is_distinct_and_leaves_no_partial_target(self):
        base0, base1, target0, package = self._prepare()
        cuts = sorted(set(list(range(0, 200)) +
                          [len(package) - 1, len(package) - 9,
                           len(package) - 41, len(package) // 2]))
        for cut in cuts:
            arc = self._receiver("cut-%d" % cut)
            self._seed(arc, base0, base1)
            with self.assertRaises(archive.HandoffTruncated):
                arc.import_handoff(ShortStream(package[:cut], 5), "base", "x")
            self.assertEqual([r.name for r in arc.list_reviews()], ["base"])
            self.assertEqual([v.key for v in arc.list_volumes()], ["p/v",
                                                                   "q/v"])
            # The same process can accept the complete package afterwards.
            arc.import_handoff(package, "base", "x")
            self.assertEqual(arc.open_review("x").read_frame("p", "v", 0),
                             target0)

    def test_corruption_is_distinct_from_truncation(self):
        base0, base1, target0, package = self._prepare()
        arc = self._receiver()
        self._seed(arc, base0, base1)
        corrupt = bytearray(package)
        corrupt[-64] ^= 0xFF
        with self.assertRaises(archive.HandoffCorrupt):
            arc.import_handoff(bytes(corrupt), "base", "x")
        self.assertEqual([r.name for r in arc.list_reviews()], ["base"])
        arc.import_handoff(package, "base", "x")
        self.assertEqual(arc.open_review("x").read_frame("q", "v", 0),
                         framed(b"q1"))

    def test_invalid_declared_range_is_rejected(self):
        base0, base1, target0, package = self._prepare()
        header_length = struct.unpack(
            ">Q", package[len(archive.HANDOFF_MAGIC):][4:12])[0]
        header = json.loads(package[HEADER_END:HEADER_END + header_length])
        records = header["frames"]
        record = records[0]
        record["length"] = record["size"] + 10 ** 6
        raw = json.dumps(header, sort_keys=True,
                         separators=(",", ":")).encode()
        rebuilt = (
            package[:len(archive.HANDOFF_MAGIC) + 4] +
            struct.pack(">Q", len(raw))
            + hashlib.sha256(raw).digest() + raw
            + package[HEADER_END + header_length:])
        arc = self._receiver()
        self._seed(arc, base0, base1)
        with self.assertRaises(archive.HandoffInvalidRange):
            arc.import_handoff(rebuilt, "base", "x")
        self.assertEqual([r.name for r in arc.list_reviews()], ["base"])

    def test_unknown_magic_and_missing_base_are_distinct(self):
        _base0, _base1, _target0, package = self._prepare()
        arc = self._receiver()
        with self.assertRaises(archive.HandoffFormatError):
            arc.import_handoff(b"NOT-A-PACKAGE" + package[13:], "base", "x")
        with self.assertRaises(archive.HandoffBaseMismatch):
            arc.import_handoff(package, "no-such-base", "x")
        self.assertEqual(arc.list_reviews(), [])


class DurabilityTests(HandoffTestBase):

    def test_imported_point_survives_restart_revoke_and_compaction(self):
        big = framed(b"big" + os.urandom(1 * MIB))
        small = framed(b"small")
        self.src.commit_many([
            archive.FrameVolume("a", "t", "compact", {0: big, 1: small}),
        ])
        self.src.register_review("base")
        corrected = framed(b"big" + os.urandom(1 * MIB))
        self.src.commit_many([
            archive.FrameVolume("a", "t", "compact", {0: corrected}),
            archive.FrameVolume("b", "t", "binary", {0: framed(b"new")}),
        ])
        self.src.register_review("target")
        package = self.src.export_handoff("base", "target")

        root = os.path.join(self.tmp, "standalone")
        package_path = os.path.join(self.tmp, "correction.pkg")
        with open(package_path, "wb") as f:
            f.write(package)

        arc = archive.open_archive(root)
        arc.commit_many([
            archive.FrameVolume("a", "t", "compact", {0: big, 1: small}),
        ])
        arc.register_review("base")
        with open(package_path, "rb") as stream:
            arc.import_handoff(stream, "base", "new-point")
        arc.close()

        os.unlink(package_path)  # the handoff package is gone

        arc = archive.open_archive(root)
        try:
            view = arc.open_review("new-point")
            self.assertEqual(view.read_frame("a", "t", 0), corrected)
            self.assertEqual(view.read_frame("b", "t", 0), framed(b"new"))
            arc.revoke_review("base")
            arc.compact()
            view = arc.open_review("new-point")
            self.assertEqual(view.read_frame("a", "t", 0), corrected)
            self.assertEqual(view.list_frames("a", "t"), [0])
        finally:
            arc.close()

        arc = archive.open_archive(root)
        try:
            view = arc.open_review("new-point")
            self.assertEqual(view.read_frame("a", "t", 0), corrected)
            self.assertEqual(view.read_frame("b", "t", 0), framed(b"new"))
        finally:
            arc.close()


class BudgetTests(HandoffTestBase):
    """The correction-station budget: at most 12 MiB of package bytes."""

    BUDGET = 12 * MIB

    def test_large_argument_insert_and_replace_plus_new_and_deleted_frames(self):
        base_big = framed(b"arg" + os.urandom(64 * MIB))
        base_small = framed(b"small-frame")
        self.src.commit_many([
            archive.FrameVolume("station-1", "tape", "compact",
                                {0: base_big, 1: base_small}),
            archive.FrameVolume("station-2", "tape", "compact",
                                {0: framed(b"other")}),
        ])
        self.src.register_review("base")

        ins_at = len(base_big) // 2
        rep_at = len(base_big) // 4
        body = bytearray(base_big)
        body[ins_at:ins_at] = os.urandom(1 * MIB)
        body[rep_at:rep_at + 1 * MIB] = os.urandom(1 * MIB)
        target_big = bytes(body)
        new_frame = framed(os.urandom(4 * MIB))
        self.src.commit_many([
            # Same collection point and volume; the small frame is gone.
            archive.FrameVolume("station-1", "tape", "compact",
                                {0: target_big}),
            # Another collection point, same volume name, new ~4 MiB frame.
            archive.FrameVolume("station-2", "tape", "compact",
                                {0: new_frame}),
        ])
        self.src.register_review("target")

        package = self.src.export_handoff("base", "target")
        self.assertLessEqual(len(package), self.BUDGET)
        self.assertGreater(len(package), 4 * MIB)  # the new frame is literal

        self.dst.commit_many([
            archive.FrameVolume("station-1", "tape", "compact",
                                {0: base_big, 1: base_small}),
            archive.FrameVolume("station-2", "tape", "compact",
                                {0: framed(b"other")}),
        ])
        self.dst.register_review("their-base")
        self.dst.import_handoff(package, "their-base", "corrected")
        view = self.dst.open_review("corrected")
        self.assert_review_matches(self, view, {
            ("station-1", "tape"): ("compact", {0: target_big}),
            ("station-2", "tape"): ("compact", {0: new_frame}),
        })
        self.assertEqual(view.list_frames("station-1", "tape"), [0])


if __name__ == "__main__":
    unittest.main(verbosity=2)
