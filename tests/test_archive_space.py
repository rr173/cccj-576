"""The collection-station space budget from the archive specification.

Scenario: one volume receives twelve sequential corrections, each one an
approximately 8 MiB, distinct, incompressible good frame.  Review points are
registered after corrections 1 and 6.  After correction 12 the station
pauses and asks for compaction; both review points must stay valid, all
three retained generations (history 1, history 6, current 12) must read back
byte for byte, and total allocated blocks must stay under 48 MiB.
"""

import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.archive_support import (  # noqa: E402
    load_archive_module, du_bytes, open_deleted_size)

archive = load_archive_module()

FRAME_MIB = 8
BUDGET_MIB = 48
TOTAL_CORRECTIONS = 12
REVIEW_AT = (1, 6)
POINT = "station-alpha"
VOLUME = "tape-0001"


def make_frame(version):
    """One ~8 MiB frame: random, incompressible content, unique per version.

    A real framed Thrift message starts with its 4-byte big-endian body
    length; keep that shape while the body is high-entropy random data.
    """
    body_size = FRAME_MIB * 1024 * 1024
    header = (body_size).to_bytes(4, "big")
    # Deterministic per-version stream so reruns are reproducible while the
    # bytes stay effectively incompressible.
    import hashlib
    seed = hashlib.sha256(
        ("correction-%d" % version).encode()).digest()
    body = bytearray()
    counter = 0
    while len(body) < body_size:
        body.extend(hashlib.sha256(seed + counter.to_bytes(8, "big")).digest())
        counter += 1
    return header + bytes(body[:body_size])


class SpaceBudgetTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="archive-budget-")
        self.root = os.path.join(self.tmp, "store")
        self.arc = archive.open_archive(self.root)
        self.frames = {}

    def tearDown(self):
        self.arc.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_twelve_corrections_two_reviews_compact_under_budget(self):
        for version in range(1, TOTAL_CORRECTIONS + 1):
            frame = make_frame(version)
            self.frames[version] = frame
            # 8 MiB body plus the 4-byte outer framing header.
            self.assertEqual(len(frame), FRAME_MIB * 1024 * 1024 + 4)
            self.arc.commit(POINT, VOLUME, "compact", {0: frame})
            if version in REVIEW_AT:
                self.arc.register_review("review-after-%d" % version)

        # Before compaction every correction is still on disk (12 * ~8 MiB);
        # this proves reclamation actually happens below.
        self.assertEqual(len(self.arc._all_objects()), TOTAL_CORRECTIONS)
        peak_before_compact = du_bytes(self.root)
        self.assertGreater(peak_before_compact,
                           TOTAL_CORRECTIONS * FRAME_MIB * 1024 * 1024 * 0.95)

        # Nothing may be held open-and-deleted at any point.
        self.assertEqual(open_deleted_size(self.root), 0)

        result = self.arc.compact()

        # Three generations survive: review@1, review@6 and current #12.
        self.assertEqual(result.live_objects, 3)
        self.assertEqual(result.removed, 9)

        used = du_bytes(self.root)
        used_mib = used / (1024 * 1024)
        print("\nallocated after compaction: %.2f MiB across %d objects"
              % (used_mib, len(self.arc._all_objects())))
        self.assertLess(
            used, BUDGET_MIB * 1024 * 1024,
            "archive uses %.2f MiB, budget is %d MiB"
            % (used_mib, BUDGET_MIB))
        self.assertEqual(open_deleted_size(self.root), 0)

        # Current state is the twelfth correction.
        self.assertEqual(
            self.arc.read_frame(POINT, VOLUME, 0), self.frames[12])

        # Both retained histories still read back byte for byte.
        for version in REVIEW_AT:
            view = self.arc.open_review("review-after-%d" % version)
            self.assertEqual(view.list_volumes()[0].protocol, "compact")
            self.assertEqual(
                view.read_frame(POINT, VOLUME, 0), self.frames[version])

        # Reopening must not change any accounting or contents.
        self.arc.close()
        self.arc = archive.open_archive(self.root)
        self.assertEqual(du_bytes(self.root), used)
        for version in REVIEW_AT:
            view = self.arc.open_review("review-after-%d" % version)
            self.assertEqual(
                view.read_frame(POINT, VOLUME, 0), self.frames[version])
        self.assertEqual(
            self.arc.read_frame(POINT, VOLUME, 0), self.frames[12])
        # And the archive remains writable and compactable.
        self.arc.commit(POINT, VOLUME, "compact", {0: self.frames[1]})
        self.arc.compact()
        self.assertEqual(
            self.arc.read_frame(POINT, VOLUME, 0), self.frames[1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
