"""Per-session segment store on top of the WAL.

Keeps an in-memory index ``(track, segno) -> WalEntry`` rebuilt from the
WAL at startup. Payloads stay in the WAL file (single source of truth)
and are read back with positioned reads, so ingestion and playback never
block each other beyond the short append critical section.
"""

from __future__ import annotations

import hashlib
import os
import threading

from wal import Wal, WalEntry

TRACKS = {"L": 0, "R": 1}
TRACK_NAMES = {0: "L", 1: "R"}


class ConflictError(Exception):
    """Same track+segment already stored with different content."""


class SegmentStore:
    def __init__(self, session_dir: str, segment_bytes: int):
        self.wal = Wal(os.path.join(session_dir, "wal.log"), segment_bytes)
        self._lock = threading.Lock()
        self._index: dict[tuple[int, int], WalEntry] = {}
        self.recovered_records = 0
        self.recovered_truncated_bytes = 0

    def open(self) -> None:
        self.wal.open()
        entries, _offset, discarded = self.wal.recover()
        with self._lock:
            for entry in entries:
                # The WAL never contains conflicts (they are rejected before
                # append), so first writer wins on a defensive setdefault.
                self._index.setdefault((entry.track, entry.segno), entry)
            self.recovered_records = len(entries)
            self.recovered_truncated_bytes = discarded

    # ------------------------------------------------------------- write
    def put(self, track: int, segno: int, payload: bytes) -> str:
        """Store one segment. Returns 'stored' or 'duplicate'.

        Raises ConflictError if the same track+segment exists with
        different content. The WAL append (write + fsync) happens before
        this returns, so a caller that got 'stored' survives a power cut.
        """
        digest = hashlib.sha1(payload).hexdigest()
        with self._lock:
            existing = self._index.get((track, segno))
            if existing is not None:
                if existing.sha1 == digest:
                    return "duplicate"
                raise ConflictError(
                    f"{TRACK_NAMES[track]} segment {segno} already stored "
                    f"with different content"
                )
            entry = self.wal.append(track, segno, payload)
            self._index[(track, segno)] = entry
            return "stored"

    # ------------------------------------------------------------- read
    def segments(self, track: int) -> list[int]:
        with self._lock:
            return sorted(s for (t, s) in self._index if t == track)

    def continuous_run(self, start: int):
        """Longest run of segments [start..end] that have BOTH tracks.

        Returns (segs, entries, next_seg, missing_next) where ``entries``
        holds (L-entry, R-entry) pairs snapped under the lock, ``next_seg``
        is the first segment after the run, and ``missing_next`` lists the
        channel names ('L'/'R') that segment is still missing.
        """
        with self._lock:
            segs: list[int] = []
            i = start
            while (0, i) in self._index and (1, i) in self._index:
                segs.append(i)
                i += 1
            missing = [TRACK_NAMES[t] for t in (0, 1) if (t, i) not in self._index]
            entries = [(self._index[(0, s)], self._index[(1, s)]) for s in segs]
        return segs, entries, i, missing

    def read_payload(self, entry: WalEntry) -> bytes:
        return self.wal.read_payload(entry)
