"""Per-session segment store on top of the WAL.

Keeps an in-memory index ``(track, segno) -> WalEntry`` rebuilt from the
WAL at startup. Payloads stay in the WAL file (single source of truth)
and are read back with positioned reads, so ingestion and playback never
block each other beyond the short append critical section.

Segment move between sessions
-----------------------------
A move of one complete pair (L+R, same number) out of session A into
session B is written as three durable records:

1. A: TYPE_MOVE_INTENT  -- "I am about to move segno to B" (digests pinned)
2. B: TYPE_MOVE         -- one CRC-framed record carrying BOTH payloads,
                           so B gains the pair all-or-nothing
3. A: TYPE_MOVED        -- tombstone hiding the pair from ingest/status/mix

If the process dies between 1 and 2 (or inside 2, leaving a torn tail
that B discards), A keeps the pair: on restart the intent is unresolved
and B has no matching import, so A rolls it back with TYPE_MOVE_ABORT.
If it dies between 2 and 3, B has the matching import record, so A's
restart turns the intent into a tombstone and the segment has moved. Either way both sessions converge on the same answer:
the whole pair is in A, or the whole pair is in B.
"""

from __future__ import annotations

import hashlib
import os
import threading

from wal import (
    Wal,
    WalEntry,
    TYPE_SEGMENT,
    TYPE_MOVED,
    TYPE_MOVE,
    TYPE_MOVE_INTENT,
    TYPE_MOVE_ABORT,
)

TRACKS = {"L": 0, "R": 1}
TRACK_NAMES = {0: "L", 1: "R"}


class ConflictError(Exception):
    """Same track+segment already stored with different content."""


class MoveConflictError(Exception):
    """Target already holds a segment of this number."""


class MoveSourceError(Exception):
    """Source does not hold a complete, live pair at this segment."""


class NotMovedError(Exception):
    """Upload for a segment that has already been moved away."""


class SegmentStore:
    def __init__(self, session_dir: str, segment_bytes: int, name: str = ""):
        self.wal = Wal(os.path.join(session_dir, "wal.log"), segment_bytes)
        self.segment_bytes = segment_bytes
        self.name = name or os.path.basename(os.path.abspath(session_dir))
        self._lock = threading.Lock()
        self._resolving = False
        self.moves_resolved = False
        self._index: dict[tuple[int, int], WalEntry] = {}
        self._moves: dict[int, dict] = {}
        self._imports: dict[int, dict] = {}
        self._intents: dict[int, dict] = {}
        self.recovered_records = 0
        self.recovered_truncated_bytes = 0

    def open(self) -> None:
        self.wal.open()
        entries, _offset, discarded = self.wal.recover()
        with self._lock:
            for entry in entries:
                if entry.rtype == TYPE_SEGMENT:
                    # The WAL never contains conflicts (they are rejected
                    # before append), so first writer wins defensively.
                    self._index.setdefault((entry.track, entry.segno), entry)
                elif entry.rtype == TYPE_MOVE_INTENT:
                    # Keep the earliest intent per segment (also the
                    # announced one that begin_intent records before phase 1).
                    self._intents.setdefault(entry.segno, entry.meta)
                elif entry.rtype == TYPE_MOVE_ABORT:
                    self._intents.pop(entry.segno, None)
                elif entry.rtype == TYPE_MOVED:
                    self._moves[entry.segno] = entry.meta
                    self._intents.pop(entry.segno, None)
                    self._index.pop((0, entry.segno), None)
                    self._index.pop((1, entry.segno), None)
                elif entry.rtype == TYPE_MOVE:
                    # Imported pair; normally the target also has the two
                    # segment records, but replay is authoritative on its own.
                    self._imports[entry.segno] = entry.meta
                    # The embedded payloads must match the meta digests;
                    # recover() already verified this, so a corrupt pair
                    # can never become playable.
                    self.wal.read_pair(entry)
                    self._index.setdefault(
                        (0, entry.segno),
                        WalEntry(0, entry.segno, entry.pair_offsets[0],
                                 self.segment_bytes, entry.meta["l_sha1"]),
                    )
                    self._index.setdefault(
                        (1, entry.segno),
                        WalEntry(1, entry.segno, entry.pair_offsets[1],
                                 self.segment_bytes, entry.meta["r_sha1"]),
                    )
            self.recovered_records = len(entries)
            self.recovered_truncated_bytes = discarded

    # ------------------------------------------------------------- write
    def put(self, track: int, segno: int, payload: bytes) -> str:
        """Store one segment. Returns 'stored' or 'duplicate'.

        Raises ConflictError if the same track+segment exists with
        different content, and NotMovedError if this segment was already
        moved to another session. The WAL append (write + fsync) happens
        before this returns, so a caller that got 'stored' survives a
        power cut.
        """
        digest = hashlib.sha1(payload).hexdigest()
        with self._lock:
            if segno in self._moves:
                raise NotMovedError(
                    f"{TRACK_NAMES[track]} segment {segno} was moved to "
                    f"session {self._moves[segno].get('to')!r}"
                )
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

    # -------------------------------------------------------------- move
    def move_source_state(self, segno: int) -> dict:
        with self._lock:
            moved = self._moves.get(segno)
            live_pair = (0, segno) in self._index and (1, segno) in self._index
            return {
                "moved": moved is not None,
                "target": (moved or {}).get("to"),
                "l_sha1": (moved or {}).get("l_sha1"),
                "r_sha1": (moved or {}).get("r_sha1"),
                "live_pair": live_pair,
                "pending_intent": segno in self._intents,
            }

    def export_pair(self, segno: int) -> tuple[bytes, bytes]:
        """Snapshot both payloads plus their digests atomically."""
        with self._lock:
            left = self._index.get((0, segno))
            right = self._index.get((1, segno))
            if left is None or right is None or segno in self._moves:
                raise MoveSourceError(
                    f"segment {segno} is not a complete live pair in session "
                    f"{self.name!r}"
                )
            l_payload = self.wal.read_payload(left)
            r_payload = self.wal.read_payload(right)
            if (hashlib.sha1(l_payload).hexdigest() != left.sha1
                    or hashlib.sha1(r_payload).hexdigest() != right.sha1):
                raise MoveSourceError(
                    f"segment {segno} payload changed underneath the move"
                )
            return l_payload, r_payload

    def begin_intent(self, target_name: str, segno: int) -> None:
        """Durably record that this pair is about to move (phase 1)."""
        with self._lock:
            if segno in self._moves or segno in self._intents:
                raise MoveSourceError(
                    f"segment {segno} is not a complete live pair in session "
                    f"{self.name!r}"
                )
            left = self._index.get((0, segno))
            right = self._index.get((1, segno))
            if left is None or right is None:
                raise MoveSourceError(
                    f"segment {segno} is not a complete live pair in session "
                    f"{self.name!r}"
                )
            meta = {"to": target_name, "l_sha1": left.sha1,
                    "r_sha1": right.sha1}
            self.wal.append_intent(target_name, segno, left.sha1, right.sha1)
            self._intents[segno] = meta

    def abort_intent(self, segno: int) -> bool:
        """Durably roll an intent back. Returns False if none was pending."""
        with self._lock:
            meta = self._intents.get(segno)
            if meta is None:
                return False
            self.wal.append_abort(segno)
            self._intents.pop(segno, None)
            return True

    def finalize_move(self, meta: dict, segno: int) -> None:
        """Durably commit the move on the source side (phase 3).

        The pair is retired. Safe to skip if already tombstoned to the
        same target, which makes retries idempotent.
        """
        with self._lock:
            if segno in self._moves:
                return
            self.wal.append_moved(meta["to"], segno, meta["l_sha1"],
                                  meta["r_sha1"])
            self._moves[segno] = dict(meta)
            self._intents.pop(segno, None)
            self._index.pop((0, segno), None)
            self._index.pop((1, segno), None)

    def pending_intents(self) -> list[tuple[int, dict]]:
        with self._lock:
            return sorted((s, dict(m)) for s, m in self._intents.items())

    def resolving(self) -> bool:
        with self._lock:
            return self._resolving

    def begin_resolving(self) -> bool:
        """Claim this store's one-shot move resolution (False if taken)."""
        with self._lock:
            if self._resolving or self.moves_resolved:
                return False
            self._resolving = True
            return True

    def resolved(self) -> None:
        with self._lock:
            self._resolving = False
            self.moves_resolved = True

    def import_evidence(self, source_name: str, segno: int,
                        l_sha1: str, r_sha1: str) -> bool:
        """Does this WAL durably hold that exact import?

        The durable log is re-read from disk (rather than trusting only
        the in-memory index) so the decision holds regardless of which
        session happens to be opened first after a crash. The store lock
        is held so a concurrent append cannot be mistaken for a torn tail
        and truncated away by our scanning descriptor.

        Read under the store lock so a concurrent append is never mistaken
        for a torn tail by the scanning descriptor.
        """
        with self._lock:
            meta = self._imports.get(segno)
            if (meta and meta.get("from") == source_name
                    and meta.get("l_sha1") == l_sha1
                    and meta.get("r_sha1") == r_sha1):
                return True
            other = Wal(self.wal.path, self.segment_bytes)
            other.open()
            try:
                entries, _offset, _discarded = other.recover()
            finally:
                other.close()
            return any(
                e.rtype == TYPE_MOVE and e.segno == segno
                and e.meta.get("from") == source_name
                and e.meta.get("l_sha1") == l_sha1
                and e.meta.get("r_sha1") == r_sha1
                for e in entries
            )

    def target_state(self, segno: int) -> dict:
        with self._lock:
            imported = self._imports.get(segno) or {}
            return {
                "has_left": (0, segno) in self._index,
                "has_right": (1, segno) in self._index,
                "imported_from": imported.get("from"),
                "imported_l_sha1": imported.get("l_sha1"),
                "imported_r_sha1": imported.get("r_sha1"),
                "moved_out_to": (self._moves.get(segno) or {}).get("to"),
            }

    def import_pair(self, source_name: str, segno: int,
                    left: bytes, right: bytes) -> str:
        """Atomically store both tracks of ``segno`` from a move.

        Returns 'stored' or 'duplicate' (the exact same import already
        happened, i.e. a retry). Raises MoveConflictError if any segment
        of this number is already present at the target -- even with
        identical content -- unless it is the very same import being
        retried.
        """
        l_sha1 = hashlib.sha1(left).hexdigest()
        r_sha1 = hashlib.sha1(right).hexdigest()
        with self._lock:
            if segno in self._moves:
                raise MoveConflictError(
                    f"segment {segno} was already moved out of this session "
                    f"to {self._moves[segno].get('to')!r}"
                )
            existing_import = self._imports.get(segno)
            if (existing_import
                    and existing_import.get("from") == source_name
                    and existing_import.get("l_sha1") == l_sha1
                    and existing_import.get("r_sha1") == r_sha1):
                # The same import is already durable here (retry after a
                # crash between this phase and the source tombstone).
                return "duplicate"
            has_left = (0, segno) in self._index
            has_right = (1, segno) in self._index
            if has_left or has_right:
                raise MoveConflictError(
                    f"target already has segment {segno} "
                    f"({','.join(n for n, ok in (('L', has_left), ('R', has_right)) if ok)})"
                )
            entry = self.wal.append_move(source_name, segno, left, right)
            self._index[(0, segno)] = WalEntry(
                0, segno, entry.pair_offsets[0], self.segment_bytes, l_sha1
            )
            self._index[(1, segno)] = WalEntry(
                1, segno, entry.pair_offsets[1], self.segment_bytes, r_sha1
            )
            self._imports[segno] = dict(entry.meta)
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

    def moved_segments(self) -> list[int]:
        with self._lock:
            return sorted(self._moves)

    def moved_info(self) -> list[dict]:
        with self._lock:
            return [
                {"seq": s, "to": m.get("to")}
                for s, m in sorted(self._moves.items())
            ]

    def read_payload(self, entry: WalEntry) -> bytes:
        return self.wal.read_payload(entry)
