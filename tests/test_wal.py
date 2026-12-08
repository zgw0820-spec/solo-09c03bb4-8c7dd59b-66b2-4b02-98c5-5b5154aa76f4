"""Unit tests for WAL torn-tail recovery and the segment store.

Run from the repo root:  python3 -m unittest discover -s tests -v
"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from store import ConflictError, SegmentStore  # noqa: E402
from wal import HEADER_SIZE, Wal  # noqa: E402

SEG = 32000  # pretend segment size


def payload(seed: int, size: int = SEG) -> bytes:
    return bytes((seed + i) & 0xFF for i in range(size))


class WalRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "wal.log")

    def tearDown(self):
        self.dir.cleanup()

    def open_wal(self):
        wal = Wal(self.path, SEG)
        wal.open()
        return wal

    def test_append_recover_roundtrip(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        wal.append(1, 1, payload(2))
        wal.append(0, 2, payload(3))
        wal.close()

        wal = self.open_wal()
        entries, offset, discarded = wal.recover()
        self.assertEqual(len(entries), 3)
        self.assertEqual(discarded, 0)
        self.assertEqual(offset, os.path.getsize(self.path))
        self.assertEqual(wal.read_payload(entries[0]), payload(1))
        self.assertEqual(wal.read_payload(entries[2]), payload(3))
        wal.close()

    def test_torn_header_is_truncated(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        good_end = wal.write_offset
        wal.simulate_torn_append(1, 1, payload(2), cut=10)  # half a header
        wal.close()
        self.assertEqual(os.path.getsize(self.path), good_end + 10)

        wal = self.open_wal()
        entries, offset, discarded = wal.recover()
        self.assertEqual(len(entries), 1)
        self.assertEqual(discarded, 10)
        self.assertEqual(os.path.getsize(self.path), good_end)
        wal.close()

    def test_torn_payload_is_truncated(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        # full header + part of the payload
        wal.simulate_torn_append(1, 1, payload(2), cut=HEADER_SIZE + 5000)
        wal.close()

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual(len(entries), 1)
        self.assertEqual(discarded, HEADER_SIZE + 5000)
        wal.close()

    def test_corrupt_payload_crc_stops_replay(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        entry2 = wal.append(1, 1, payload(2))
        wal.append(0, 2, payload(3))
        wal.close()
        # flip one byte inside the second record's payload
        with open(self.path, "r+b") as f:
            f.seek(entry2.payload_offset + 100)
            f.write(b"\xaa")

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual([e.segno for e in entries], [1])
        self.assertGreater(discarded, 0)
        wal.close()

    def test_append_after_recovery_lands_at_truncated_end(self):
        wal = self.open_wal()
        wal.append(0, 1, payload(1))
        good_end = wal.write_offset
        wal.simulate_torn_append(1, 1, payload(2), cut=17)
        wal.close()

        wal = self.open_wal()
        wal.recover()
        self.assertEqual(wal.write_offset, good_end)
        wal.append(1, 1, payload(9))
        wal.close()

        wal = self.open_wal()
        entries, _offset, discarded = wal.recover()
        self.assertEqual(discarded, 0)
        self.assertEqual(len(entries), 2)
        self.assertEqual(wal.read_payload(entries[1]), payload(9))
        wal.close()


class SegmentStoreTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.store = SegmentStore(self.dir.name, SEG)
        self.store.open()

    def tearDown(self):
        self.store.wal.close()
        self.dir.cleanup()

    def test_duplicate_and_conflict(self):
        p = payload(1)
        self.assertEqual(self.store.put(0, 1, p), "stored")
        self.assertEqual(self.store.put(0, 1, p), "duplicate")
        with self.assertRaises(ConflictError):
            self.store.put(0, 1, payload(99))

    def test_continuous_run_and_missing_channels(self):
        self.store.put(0, 1, payload(1))
        self.store.put(1, 1, payload(2))
        self.store.put(0, 2, payload(3))          # R:2 missing
        self.store.put(0, 3, payload(4))
        self.store.put(1, 3, payload(5))
        segs, entries, next_seg, missing = self.store.continuous_run(1)
        self.assertEqual(segs, [1])
        self.assertEqual(len(entries), 1)
        self.assertEqual(next_seg, 2)
        self.assertEqual(missing, ["R"])
        segs, _, next_seg, missing = self.store.continuous_run(2)
        self.assertEqual(segs, [])
        self.assertEqual(next_seg, 2)
        self.assertEqual(missing, ["R"])

    def test_unpaired_track_survives_restart(self):
        self.store.put(0, 1, payload(1))  # L only
        self.store.wal.close()

        reopened = SegmentStore(self.dir.name, SEG)
        reopened.open()
        self.assertEqual(reopened.segments(0), [1])
        self.assertEqual(reopened.segments(1), [])
        reopened.put(1, 1, payload(2))  # pair it up after restart
        segs, _, next_seg, missing = reopened.continuous_run(1)
        self.assertEqual(segs, [1])
        self.assertEqual(next_seg, 2)
        self.assertEqual(missing, ["L", "R"])
        reopened.wal.close()


if __name__ == "__main__":
    unittest.main()
