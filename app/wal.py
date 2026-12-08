"""Append-only write-ahead log with CRC-framed records and torn-tail recovery.

Record layout (all integers little-endian)::

    offset  size  field
    0       4     magic  b"PWAL"
    4       1     format version (=1)
    5       1     track  (0 = L, 1 = R; 0 for MOVE / MOVED records)
    6       1     record type (0 = segment, 1 = moved marker, 2 = move pair)
    7       1     flags (must be 0)
    8       4     segment number (uint32, starts at 1)
    12      4     payload length in bytes (uint32)
    16      4     crc32(payload)
    20      4     crc32(header bytes 0..19)
    24      N     payload

Record types
------------
TYPE_SEGMENT (0)
    payload is the raw PCM of one track, exactly ``expected_payload_len``.
TYPE_MOVED (1) -- source side of a move
    payload = uint32 meta_len | UTF-8 JSON {"to", "l_sha1", "r_sha1"}
    Marks both tracks of ``segno`` as moved out of this session.
TYPE_MOVE (2) -- target side of a move
    payload = uint32 meta_len | UTF-8 JSON {"from", "l_sha1", "r_sha1"}
              | L PCM (expected_payload_len) | R PCM (expected_payload_len)
    One CRC-framed record holding both tracks, so the import into the
    target is all-or-nothing even if the process dies mid-append.
TYPE_MOVE_INTENT (3) -- source, phase 1
    payload = uint32 meta_len | UTF-8 JSON {"to", "l_sha1", "r_sha1"}
    Durable announcement that the pair is about to move to ``to``.
TYPE_MOVE_ABORT (4) -- source, rollback
    payload = empty. Cancels a pending TYPE_MOVE_INTENT that never made
    it to the target.

A record is durable only after ``append*()`` returns (write + fsync).
On ``recover()`` the log is scanned from byte 0; the first record that
fails any check (short read, bad magic/version/type/flags, bad header CRC,
bad payload CRC, wrong payload shape) is treated as a torn tail: the file
is truncated at that record's start offset and everything from there on
is discarded.
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
import zlib
from dataclasses import dataclass

MAGIC = b"PWAL"
VERSION = 1

TYPE_SEGMENT = 0
TYPE_MOVED = 1     # source tombstone (also doubles as the move commit)
TYPE_MOVE = 2      # target import: one record carrying both payloads
TYPE_MOVE_INTENT = 3   # source: "about to move this pair to <to>"
TYPE_MOVE_ABORT = 4    # source: roll back an intent that never reached target
KNOWN_TYPES = (TYPE_SEGMENT, TYPE_MOVED, TYPE_MOVE,
               TYPE_MOVE_INTENT, TYPE_MOVE_ABORT)

MAX_META_BYTES = 4096


def _meta_blob(meta: dict) -> bytes:
    return json.dumps(meta, sort_keys=True, ensure_ascii=True,
                      separators=(",", ":")).encode("utf-8")

# magic, version, track, rtype, flags, segno, payload len, payload crc
_HEAD_BODY = struct.Struct("<4sBBBBIII")
_HEAD_CRC = struct.Struct("<I")
HEADER_SIZE = _HEAD_BODY.size + _HEAD_CRC.size  # 24 bytes


class WalFormatError(ValueError):
    """A record payload does not match the layout for its record type."""


@dataclass(frozen=True)
class WalEntry:
    """A validated record's location inside the WAL file."""

    track: int  # 0 = L, 1 = R
    segno: int
    payload_offset: int  # absolute file offset of the record payload
    payload_len: int
    sha1: str  # digest of the payload for segments; "" for meta records
    rtype: int = TYPE_SEGMENT
    meta: dict | None = None
    # For TYPE_MOVE: absolute offsets of the embedded L and R payloads.
    pair_offsets: tuple[int, int] | None = None


def _parse_meta(payload: bytes, expected_payload_len: int, rtype: int):
    """Validate a meta record payload and return (meta, meta_len)."""
    if rtype == TYPE_MOVE_ABORT:
        if payload:
            raise WalFormatError("abort record must have an empty payload")
        return {}, 0
    if len(payload) < 4:
        raise WalFormatError("meta payload shorter than its length prefix")
    (meta_len,) = struct.unpack_from("<I", payload, 0)
    if meta_len > MAX_META_BYTES:
        raise WalFormatError("meta block too large")
    if rtype == TYPE_MOVE:
        wanted = 4 + meta_len + 2 * expected_payload_len
    else:  # TYPE_MOVED / TYPE_MOVE_INTENT
        wanted = 4 + meta_len
    if len(payload) != wanted:
        raise WalFormatError(
            f"payload length {len(payload)} does not match record type {rtype} "
            f"(meta {meta_len}, segment {expected_payload_len})"
        )
    try:
        meta = json.loads(payload[4:4 + meta_len].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise WalFormatError(f"bad meta JSON: {exc}") from None
    if not isinstance(meta, dict):
        raise WalFormatError("meta must be a JSON object")
    if rtype == TYPE_MOVE:
        if not isinstance(meta.get("from"), str) or not meta["from"]:
            raise WalFormatError("move meta is missing 'from'")
        left = payload[4 + meta_len:4 + meta_len + expected_payload_len]
        right = payload[4 + meta_len + expected_payload_len:]
        if hashlib.sha1(left).hexdigest() != meta.get("l_sha1"):
            raise WalFormatError("L payload digest does not match meta")
        if hashlib.sha1(right).hexdigest() != meta.get("r_sha1"):
            raise WalFormatError("R payload digest does not match meta")
    else:
        if not isinstance(meta.get("to"), str) or not meta["to"]:
            raise WalFormatError(f"record type {rtype} is missing 'to'")
    return meta, meta_len


class Wal:
    def __init__(self, path: str, expected_payload_len: int):
        self.path = path
        self.expected_payload_len = expected_payload_len
        self._fd: int | None = None
        self.write_offset = 0  # first byte after the last valid record

    # ---------------------------------------------------------- lifecycle
    @property
    def fd(self) -> int:
        if self._fd is None:
            raise RuntimeError("WAL is not open")
        return self._fd

    def open(self) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        existed = os.path.exists(self.path)
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        if not existed:
            # make the directory entry itself durable
            dirfd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dirfd)
            finally:
                os.close(dirfd)

    def close(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    # ------------------------------------------------------------- write
    @staticmethod
    def build_record(track: int, segno: int, payload: bytes,
                     rtype: int = TYPE_SEGMENT) -> bytes:
        body = _HEAD_BODY.pack(
            MAGIC, VERSION, track, rtype, 0, segno, len(payload),
            zlib.crc32(payload),
        )
        return body + _HEAD_CRC.pack(zlib.crc32(body)) + payload

    def _entry_from_payload(self, track: int, segno: int, rtype: int,
                            payload_offset: int, payload: bytes) -> WalEntry:
        if rtype == TYPE_SEGMENT:
            return WalEntry(
                track, segno, payload_offset, len(payload),
                hashlib.sha1(payload).hexdigest(),
            )
        if rtype == TYPE_MOVE_ABORT:
            return WalEntry(track, segno, payload_offset, 0, "", rtype, {})
        meta, meta_len = _parse_meta(
            payload, self.expected_payload_len, rtype
        )
        if rtype == TYPE_MOVE:
            l_off = payload_offset + 4 + meta_len
            r_off = l_off + self.expected_payload_len
            return WalEntry(
                track, segno, payload_offset, len(payload), "", rtype,
                meta, (l_off, r_off),
            )
        return WalEntry(
            track, segno, payload_offset, len(payload), "", rtype, meta, None
        )

    def _append_record(self, track: int, segno: int, rtype: int,
                       payload: bytes) -> WalEntry:
        record = self.build_record(track, segno, payload, rtype)
        offset = self.write_offset
        view = memoryview(record)
        written = 0
        while written < len(record):
            written += os.pwrite(self.fd, view[written:], offset + written)
        os.fsync(self.fd)
        self.write_offset = offset + len(record)
        return self._entry_from_payload(track, segno, rtype,
                                        offset + HEADER_SIZE, payload)

    def append(self, track: int, segno: int, payload: bytes) -> WalEntry:
        """Append one segment record and fsync. Durable once it returns."""
        return self._append_record(track, segno, TYPE_SEGMENT, payload)

    @staticmethod
    def build_move_record(source_name: str, segno: int, left: bytes,
                          right: bytes) -> bytes:
        meta = {
            "from": source_name,
            "l_sha1": hashlib.sha1(left).hexdigest(),
            "r_sha1": hashlib.sha1(right).hexdigest(),
        }
        blob = _meta_blob(meta)
        payload = struct.pack("<I", len(blob)) + blob + left + right
        return Wal.build_record(0, segno, payload, TYPE_MOVE)

    def append_move(self, source_name: str, segno: int, left: bytes,
                    right: bytes) -> WalEntry:
        """Durably import both tracks into this WAL as one atomic record."""
        record = self.build_move_record(source_name, segno, left, right)
        return self._append_record(
            0, segno, TYPE_MOVE, record[HEADER_SIZE:]
        )

    @staticmethod
    def build_moved_record(target_name: str, segno: int, l_sha1: str,
                           r_sha1: str) -> bytes:
        blob = _meta_blob({"to": target_name, "l_sha1": l_sha1,
                           "r_sha1": r_sha1})
        payload = struct.pack("<I", len(blob)) + blob
        return Wal.build_record(0, segno, payload, TYPE_MOVED)

    def append_moved(self, target_name: str, segno: int, l_sha1: str,
                     r_sha1: str) -> WalEntry:
        """Durably mark both tracks of ``segno`` as moved out of this session."""
        record = self.build_moved_record(target_name, segno, l_sha1, r_sha1)
        return self._append_record(
            0, segno, TYPE_MOVED, record[HEADER_SIZE:]
        )

    @staticmethod
    def build_intent_record(target_name: str, segno: int, l_sha1: str,
                            r_sha1: str) -> bytes:
        blob = _meta_blob({"to": target_name, "l_sha1": l_sha1,
                           "r_sha1": r_sha1})
        payload = struct.pack("<I", len(blob)) + blob
        return Wal.build_record(0, segno, payload, TYPE_MOVE_INTENT)

    def append_intent(self, target_name: str, segno: int, l_sha1: str,
                      r_sha1: str) -> WalEntry:
        """Phase 1 of a move: durably announce it on the source."""
        record = self.build_intent_record(target_name, segno, l_sha1, r_sha1)
        return self._append_record(
            0, segno, TYPE_MOVE_INTENT, record[HEADER_SIZE:]
        )

    def append_abort(self, segno: int) -> WalEntry:
        """Phase 0 rollback: durably cancel a pending intent."""
        return self._append_record(0, segno, TYPE_MOVE_ABORT, b"")

    def read_pair(self, entry: WalEntry) -> tuple[bytes, bytes]:
        """Read both payloads of a TYPE_MOVE record with one snapshot."""
        assert entry.pair_offsets is not None
        l_off, r_off = entry.pair_offsets
        return (
            os.pread(self.fd, self.expected_payload_len, l_off),
            os.pread(self.fd, self.expected_payload_len, r_off),
        )

    def simulate_torn_append(self, track: int, segno: int, payload: bytes,
                             cut: int) -> int:
        """DEBUG ONLY: write just the first ``cut`` bytes of a segment
        record and fsync, mimicking a power cut during an append."""
        return self.simulate_torn_append_record(
            self.build_record(track, segno, payload), cut
        )

    def simulate_torn_append_record(self, record: bytes, cut: int) -> int:
        """DEBUG ONLY: write only the first ``cut`` bytes of ``record`` and
        fsync. The caller is expected to kill the process right afterwards;
        ``write_offset`` is deliberately not advanced."""
        cut = max(1, min(cut, len(record) - 1))  # keep it genuinely torn
        offset = self.write_offset
        view = memoryview(record[:cut])
        written = 0
        while written < cut:
            written += os.pwrite(self.fd, view[written:], offset + written)
        os.fsync(self.fd)
        return offset

    # ---------------------------------------------------------- recovery
    def recover(self) -> tuple[list[WalEntry], int, int]:
        """Replay the log. Returns (valid entries, valid end offset,
        discarded tail bytes). A torn/corrupt tail is truncated in place."""
        size = os.fstat(self.fd).st_size
        entries: list[WalEntry] = []
        offset = 0
        while offset + HEADER_SIZE <= size:
            header = os.pread(self.fd, HEADER_SIZE, offset)
            (magic, version, track, rtype, flags, segno, plen, pcrc) = \
                _HEAD_BODY.unpack(header[:_HEAD_BODY.size])
            (hcrc,) = _HEAD_CRC.unpack(header[_HEAD_BODY.size:])
            if magic != MAGIC or version != VERSION:
                break
            if track not in (0, 1) or rtype not in KNOWN_TYPES or flags != 0:
                break
            if zlib.crc32(header[:_HEAD_BODY.size]) != hcrc:
                break
            if segno < 1:
                break
            if rtype == TYPE_SEGMENT and plen != self.expected_payload_len:
                break
            if offset + HEADER_SIZE + plen > size:
                break  # payload only partially written
            payload = os.pread(self.fd, plen, offset + HEADER_SIZE)
            if zlib.crc32(payload) != pcrc:
                break
            try:
                entry = self._entry_from_payload(
                    track, segno, rtype, offset + HEADER_SIZE, payload
                )
            except WalFormatError:
                break
            entries.append(entry)
            offset += HEADER_SIZE + plen

        discarded = size - offset
        if discarded:
            os.ftruncate(self.fd, offset)
            os.fsync(self.fd)
        self.write_offset = offset
        return entries, offset, discarded

    # ------------------------------------------------------------- read
    def read_payload(self, entry: WalEntry) -> bytes:
        """Positioned read; safe to call while other threads append."""
        return os.pread(self.fd, entry.payload_len, entry.payload_offset)
