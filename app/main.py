"""FastAPI ingest + on-demand stereo mix for a two-track field recording.

Left and right tracks arrive as separate fixed-length PCM segments,
numbered from 1, possibly out of order. Every accepted segment is
appended to the session WAL and fsynced before the ACK goes out.
"""

from __future__ import annotations

import io
import logging
import os
import re
import threading
import wave

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse, Response

from store import SegmentStore, ConflictError, TRACKS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("pcm-ingest")

# ------------------------------------------------------------------ config
SAMPLE_RATE = int(os.environ.get("SAMPLE_RATE", "16000"))
SEGMENT_SECONDS = float(os.environ.get("SEGMENT_SECONDS", "1"))
SAMPLE_WIDTH = 2  # bytes, 16-bit little-endian mono per track
SEGMENT_BYTES = int(SAMPLE_RATE * SEGMENT_SECONDS) * SAMPLE_WIDTH
DATA_DIR = os.environ.get("DATA_DIR", "./data")
ENABLE_DEBUG_CRASH = os.environ.get("ENABLE_DEBUG_CRASH", "") == "1"

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

app = FastAPI(title="PCM segment ingest & stereo mix")

_stores: dict[str, SegmentStore] = {}
_stores_lock = threading.Lock()
_SESSION_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def get_store(session: str) -> SegmentStore:
    if not _SESSION_RE.match(session):
        raise HTTPException(400, "invalid session name")
    with _stores_lock:
        store = _stores.get(session)
        if store is None:
            store = SegmentStore(os.path.join(DATA_DIR, session), SEGMENT_BYTES)
            store.open()
            _stores[session] = store
            log.info(
                "session %r: recovered %d WAL records, discarded %d torn tail bytes",
                session, store.recovered_records, store.recovered_truncated_bytes,
            )
        return store


# ------------------------------------------------------------------ ingest
@app.post("/sessions/{session}/segments/{track}/{seq}", status_code=201)
async def put_segment(session: str, track: str, seq: int, request: Request):
    t = TRACKS.get(track.upper())
    if t is None:
        raise HTTPException(400, "track must be L or R")
    if seq < 1:
        raise HTTPException(422, "segment numbers start at 1")
    payload = await request.body()
    if len(payload) != SEGMENT_BYTES:
        raise HTTPException(
            422,
            f"segment must be exactly {SEGMENT_BYTES} bytes "
            f"({SAMPLE_RATE} Hz x {SEGMENT_SECONDS}s x {SAMPLE_WIDTH}B), "
            f"got {len(payload)}",
        )
    store = get_store(session)
    try:
        result = await run_in_threadpool(store.put, t, seq, payload)
    except ConflictError as exc:
        raise HTTPException(409, str(exc))
    body = {"session": session, "track": track.upper(), "seq": seq}
    if result == "duplicate":
        return JSONResponse({**body, "status": "duplicate"}, status_code=200)
    return {**body, "status": "stored"}


# -------------------------------------------------------------------- mix
def _interleave(left: bytes, right: bytes) -> bytearray:
    """Interleave two mono 16-bit LE tracks into stereo frames."""
    frame = bytearray(len(left) * 2)
    frame[0::4] = left[0::2]
    frame[1::4] = left[1::2]
    frame[2::4] = right[0::2]
    frame[3::4] = right[1::2]
    return frame


def _build_wav(store: SegmentStore, entries) -> bytes:
    stereo = bytearray()
    for l_entry, r_entry in entries:
        stereo += _interleave(
            store.read_payload(l_entry), store.read_payload(r_entry)
        )
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setnchannels(2)
        wav.setsampwidth(SAMPLE_WIDTH)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(bytes(stereo))
    return buf.getvalue()


@app.get("/sessions/{session}/mix")
def mix(session: str, start: int = 1):
    if start < 1:
        raise HTTPException(422, "start segment must be >= 1")
    store = get_store(session)
    segs, entries, next_seg, missing = store.continuous_run(start)
    headers = {
        "X-Mix-Next-Segment": str(next_seg),
        "X-Mix-Next-Missing-Channels": ",".join(missing),
    }
    if not segs:
        return JSONResponse(
            {
                "detail": f"no complete segments from {start}",
                "next_segment": next_seg,
                "missing_channels": missing,
            },
            status_code=404,
            headers=headers,
        )
    wav_bytes = _build_wav(store, entries)
    headers.update({
        "X-Mix-Start-Segment": str(segs[0]),
        "X-Mix-End-Segment": str(segs[-1]),
        "X-Mix-Segment-Count": str(len(segs)),
    })
    return Response(content=wav_bytes, media_type="audio/wav", headers=headers)


# ------------------------------------------------------------------ status
@app.get("/sessions/{session}/status")
def status(session: str):
    store = get_store(session)
    left = store.segments(0)
    right = store.segments(1)
    both = set(left) & set(right)
    prefix = 0
    while prefix + 1 in both:
        prefix += 1
    return {
        "session": session,
        "spec": {
            "sample_rate": SAMPLE_RATE,
            "segment_seconds": SEGMENT_SECONDS,
            "sample_width": SAMPLE_WIDTH,
            "segment_bytes": SEGMENT_BYTES,
        },
        "tracks": {"L": left, "R": right},
        "complete_prefix_from_1": prefix,
        "wal": {
            "valid_bytes": store.wal.write_offset,
            "recovered_records": store.recovered_records,
            "recovered_truncated_bytes": store.recovered_truncated_bytes,
        },
    }


# ----------------------------------------------------------- debug: crash
if ENABLE_DEBUG_CRASH:
    @app.post("/debug/crash")
    def debug_crash(session: str, track: str, seq: int, cut: int = 10):
        """Write a torn WAL record, fsync, then die (simulated power cut)."""
        t = TRACKS.get(track.upper())
        if t is None:
            raise HTTPException(400, "track must be L or R")
        store = get_store(session)
        payload = bytes((i * 31 + seq) & 0xFF for i in range(SEGMENT_BYTES))
        offset = store.wal.simulate_torn_append(t, seq, payload, cut)
        log.warning(
            "simulated crash: wrote %d torn bytes at WAL offset %d, exiting",
            cut, offset,
        )
        os._exit(1)


# ------------------------------------------------------------------- page
@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
