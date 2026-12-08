"""Append-only write-ahead log with CRC-framed records and torn-tail recovery.

Record layout (all integers little-endian)::

    offset  size  field
    0       4     magic  b"PWAL"
    4       1     format version (=1)
    5       1     track  (0 = L, 1 = R)
    6       2     reserved (0)
    8       4     segment number (uint32, starts at 1)
    12      4     payload length in bytes (uint32)
    16      4     crc32(payload)
    20      4     crc32(header bytes 0..19)
    24      N     payload (raw PCM)

A record is durable only after ``append()`` returns (write + fsync).
On ``recover()`` the log is scanned from byte 0; the first record that
fails any check (short read, bad magic/version, bad header CRC, bad
payload CRC, unexpected payload length) is treated as a torn tail:
the file is truncated at that record's start offset and everything
from there on is discarded.
"""

from __future__ import annotations

import hashlib
import os
import struct
import zlib
from dataclasses import dataclass

MAGIC = b"PWAL"
VERSION = 1

_HEAD_BODY = struct.Struct("<4sBBHIII")  # everything except the header CRC
_HEAD_CRC = struct.Struct("<I")
HEADER_SIZE = _HEAD_BODY.size + _HEAD_CRC.size  # 24 bytes


@dataclass(frozen=True)
class WalEntry:
    """A validated record's location inside the WAL file."""

    track: int  # 0 = L, 1 = R
    segno: int
    payload_offset: int  # absolute file offset of the payload
    payload_len: int
    sha1: str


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
    def build_record(track: int, segno: int, payload: bytes) -> bytes:
        body = _HEAD_BODY.pack(
            MAGIC, VERSION, track, 0, segno, len(payload), zlib.crc32(payload)
        )
        return body + _HEAD_CRC.pack(zlib.crc32(body)) + payload

    def append(self, track: int, segno: int, payload: bytes) -> WalEntry:
        """Append one record and fsync. Durable once it returns."""
        record = self.build_record(track, segno, payload)
        offset = self.write_offset
        view = memoryview(record)
        written = 0
        while written < len(record):
            written += os.pwrite(self.fd, view[written:], offset + written)
        os.fsync(self.fd)
        self.write_offset = offset + len(record)
        return WalEntry(
            track, segno, offset + HEADER_SIZE, len(payload),
            hashlib.sha1(payload).hexdigest(),
        )

    def simulate_torn_append(self, track: int, segno: int, payload: bytes,
                             cut: int) -> int:
        """DEBUG ONLY: write just the first ``cut`` bytes of a record and
        fsync, mimicking a power cut in the middle of an append. The caller
        is expected to kill the process right after this returns."""
        record = self.build_record(track, segno, payload)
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
            magic, version, track, _reserved, segno, plen, pcrc = \
                _HEAD_BODY.unpack(header[:_HEAD_BODY.size])
            (hcrc,) = _HEAD_CRC.unpack(header[_HEAD_BODY.size:])
            if magic != MAGIC or version != VERSION or track not in (0, 1):
                break
            if zlib.crc32(header[:_HEAD_BODY.size]) != hcrc:
                break
            if plen != self.expected_payload_len:
                break
            if offset + HEADER_SIZE + plen > size:
                break  # payload only partially written
            payload = os.pread(self.fd, plen, offset + HEADER_SIZE)
            if zlib.crc32(payload) != pcrc:
                break
            entries.append(WalEntry(
                track, segno, offset + HEADER_SIZE, plen,
                hashlib.sha1(payload).hexdigest(),
            ))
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
