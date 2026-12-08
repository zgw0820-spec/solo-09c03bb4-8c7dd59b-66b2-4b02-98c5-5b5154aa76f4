"""Tests for moving one complete segment pair between sessions.

Run from the repo root:  python3 -m unittest discover -s tests -v
"""

import hashlib
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from store import (  # noqa: E402
    ConflictError,
    MoveConflictError,
    MoveSourceError,
    NotMovedError,
    SegmentStore,
)

SEG = 32000


def payload(seed: int, size: int = SEG) -> bytes:
    return bytes((seed + i) & 0xFF for i in range(size))


class MoveStoreTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.src = SegmentStore(os.path.join(self.dir.name, "tmp"), SEG, "tmp")
        self.src.open()
        self.dst = SegmentStore(os.path.join(self.dir.name, "real"), SEG, "real")
        self.dst.open()

    def tearDown(self):
        for store in (self.src, self.dst):
            store.wal.close()
        self.dir.cleanup()

    def _seed_source(self, seq=3, seed=1):
        self.src.put(0, seq, payload(seed))
        self.src.put(1, seq, payload(seed + 100))

    def _move(self, seq=3):
        left, right = self.src.export_pair(seq)
        l_sha1 = hashlib.sha1(left).hexdigest()
        r_sha1 = hashlib.sha1(right).hexdigest()
        self.src.begin_intent("real", seq)
        self.dst.import_pair("tmp", seq, left, right)
        self.src.finalize_move({"to": "real", "l_sha1": l_sha1,
                                "r_sha1": r_sha1}, seq)

    # ------------------------------------------------------------ happy path
    def test_move_relocates_whole_pair(self):
        self._seed_source()
        self._move()
        self.assertEqual(self.src.segments(0), [])
        self.assertEqual(self.src.segments(1), [])
        self.assertEqual(self.src.moved_info(), [{"seq": 3, "to": "real"}])
        self.assertEqual(self.dst.segments(0), [3])
        self.assertEqual(self.dst.segments(1), [3])
        # target can play it as stereo right away
        segs, entries, _next, _missing = self.dst.continuous_run(3)
        self.assertEqual(segs, [3])
        self.assertEqual(self.dst.read_payload(entries[0][0]), payload(1))
        self.assertEqual(self.dst.read_payload(entries[0][1]), payload(101))

    def test_source_mix_sees_missing_segment_after_move(self):
        self._seed_source()
        self._move()
        segs, _entries, next_seg, missing = self.src.continuous_run(3)
        self.assertEqual(segs, [])
        self.assertEqual(next_seg, 3)
        self.assertEqual(missing, ["L", "R"])

    def test_late_upload_to_source_reports_moved(self):
        self._seed_source()
        self._move()
        with self.assertRaises(NotMovedError):
            self.src.put(0, 3, payload(1))

    def test_retry_to_correct_target_keeps_dedupe_rule(self):
        self._seed_source()
        self._move()
        left, right = payload(1), payload(101)
        self.assertEqual(self.dst.put(0, 3, left), "duplicate")
        self.assertEqual(self.dst.put(1, 3, right), "duplicate")
        with self.assertRaises(ConflictError):
            self.dst.put(0, 3, payload(9))

    # ------------------------------------------------------------- conflicts
    def test_target_with_one_track_of_same_number_rejects_move(self):
        self.dst.put(0, 3, payload(7))          # only L, different content
        self._seed_source()
        with self.assertRaises(MoveConflictError):
            self.dst.import_pair("tmp", 3, payload(1), payload(101))
        # source untouched and no pending intent left behind
        self.assertEqual(self.src.segments(0), [3])
        self.assertEqual(self.src.segments(1), [3])
        self.assertEqual(self.src.pending_intents(), [])

    def test_target_with_identical_content_still_rejects_new_move(self):
        # "只认同号存在即冲突" -- even identical single-track content blocks it
        self.dst.put(0, 3, payload(1))
        self._seed_source()
        with self.assertRaises(MoveConflictError):
            self.dst.import_pair("tmp", 3, payload(1), payload(101))

    def test_incomplete_source_pair_is_not_movable(self):
        self.src.put(0, 3, payload(1))
        with self.assertRaises(MoveSourceError):
            self.src.export_pair(3)

    def test_move_to_self_is_rejected_by_api_layer(self):
        # store-level guard: same store cannot import from itself cleanly
        self._seed_source()
        with self.assertRaises(MoveConflictError):
            self.src.import_pair("tmp", 3, payload(1), payload(101))

    # ------------------------------------------------------- crash recovery
    def test_crash_before_target_import_keeps_pair_in_source(self):
        """Intent durable, target has nothing: recovery must roll back."""
        self._seed_source()
        left, right = self.src.export_pair(3)
        self.src.begin_intent("real", 3)
        self.src.wal.close()
        self.dst.wal.close()

        src = SegmentStore(os.path.join(self.dir.name, "tmp"), SEG, "tmp")
        src.open()
        self.assertEqual(src.pending_intents(), [(3, {
            "to": "real",
            "l_sha1": hashlib.sha1(left).hexdigest(),
            "r_sha1": hashlib.sha1(right).hexdigest(),
        })])
        # the recovery resolver decides from the durable target WAL
        dst = SegmentStore(os.path.join(self.dir.name, "real"), SEG, "real")
        dst.open()
        self.assertFalse(dst.import_evidence(
            "tmp", 3, hashlib.sha1(left).hexdigest(),
            hashlib.sha1(right).hexdigest()))
        src.abort_intent(3)
        self.assertEqual(src.pending_intents(), [])
        self.assertEqual(src.segments(0), [3])
        self.assertEqual(src.segments(1), [3])
        self.assertEqual(dst.segments(0), [])
        src.wal.close()

    def test_crash_after_target_import_commits_move_on_restart(self):
        """Import durable, tombstone lost: recovery must commit."""
        self._seed_source()
        left, right = self.src.export_pair(3)
        self.src.begin_intent("real", 3)
        self.dst.import_pair("tmp", 3, left, right)
        self.src.wal.close()
        self.dst.wal.close()

        src = SegmentStore(os.path.join(self.dir.name, "tmp"), SEG, "tmp")
        src.open()
        dst = SegmentStore(os.path.join(self.dir.name, "real"), SEG, "real")
        dst.open()
        l_sha1 = hashlib.sha1(left).hexdigest()
        r_sha1 = hashlib.sha1(right).hexdigest()
        self.assertTrue(dst.import_evidence("tmp", 3, l_sha1, r_sha1))
        meta = src.pending_intents()[0][1]
        src.finalize_move(meta, 3)
        self.assertEqual(src.segments(0), [])
        self.assertEqual(src.segments(1), [])
        self.assertEqual(dst.segments(0), [3])
        self.assertEqual(dst.segments(1), [3])
        src.wal.close()
        dst.wal.close()

    def test_torn_target_import_is_discarded_and_move_rolls_back(self):
        """Half-written import record on the target = no import at all."""
        self._seed_source()
        left, right = self.src.export_pair(3)
        l_sha1 = hashlib.sha1(left).hexdigest()
        r_sha1 = hashlib.sha1(right).hexdigest()
        self.src.begin_intent("real", 3)
        record = self.dst.wal.build_move_record("tmp", 3, left, right)
        self.dst.wal.simulate_torn_append_record(record, cut=31)
        self.src.wal.close()
        self.dst.wal.close()

        src = SegmentStore(os.path.join(self.dir.name, "tmp"), SEG, "tmp")
        src.open()
        dst = SegmentStore(os.path.join(self.dir.name, "real"), SEG, "real")
        dst.open()
        self.assertEqual(dst.recovered_truncated_bytes, 31)
        self.assertFalse(dst.import_evidence("tmp", 3, l_sha1, r_sha1))
        src.abort_intent(3)
        self.assertEqual(src.segments(0), [3])
        self.assertEqual(src.segments(1), [3])
        self.assertEqual(dst.segments(0), [])
        src.wal.close()
        dst.wal.close()

    def test_successful_move_survives_restart(self):
        self._seed_source()
        self._move()
        self.src.wal.close()
        self.dst.wal.close()

        src = SegmentStore(os.path.join(self.dir.name, "tmp"), SEG, "tmp")
        src.open()
        dst = SegmentStore(os.path.join(self.dir.name, "real"), SEG, "real")
        dst.open()
        self.assertEqual(src.segments(0), [])
        self.assertEqual(src.moved_info(), [{"seq": 3, "to": "real"}])
        self.assertEqual(dst.segments(0), [3])
        self.assertEqual(dst.segments(1), [3])
        self.assertEqual(dst.continuous_run(3)[0], [3])
        # a re-run of the same move is still a no-op at the target
        self.assertEqual(
            dst.import_pair("tmp", 3, payload(1), payload(101)), "duplicate"
        )
        src.wal.close()
        dst.wal.close()


if __name__ == "__main__":
    unittest.main()
