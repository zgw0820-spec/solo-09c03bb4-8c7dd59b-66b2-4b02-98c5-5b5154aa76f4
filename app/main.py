"""FastAPI ingest + on-demand stereo mix for a two-track field recording.

Left and right tracks arrive as separate fixed-length PCM segments,
numbered from 1, possibly out of order. Every accepted segment is
appended to the session WAL and fsynced before the ACK goes out.
"""

from __future__ import annotations

import hashlib
import io
import logging
import os
import re
import threading
import wave

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel

from store import (
    SegmentStore,
    ConflictError,
    MoveConflictError,
    MoveSourceError,
    NotMovedError,
    TRACKS,
)
from wal import HEADER_SIZE, Wal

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
# Re-entrant: opening a session that has a pending move may open its target,
# whose recovery may in turn look at the original session again.
_stores_lock = threading.RLock()
_SESSION_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
# Serialises moves between any two sessions in this process. Combined with
# the per-store WAL lock, phases (source intent -> target import -> source
# tombstone) never interleave with another move or with an upload racing
# into the target's same segment number.
_move_lock = threading.Lock()


def _valid_session(session: str) -> None:
    if not _SESSION_RE.match(session):
        raise HTTPException(400, "invalid session name")


def get_store(session: str) -> SegmentStore:
    _valid_session(session)
    with _stores_lock:
        store = _stores.get(session)
        if store is None:
            store = SegmentStore(
                os.path.join(DATA_DIR, session), SEGMENT_BYTES, name=session
            )
            store.open()
            _stores[session] = store
            log.info(
                "session %r: recovered %d WAL records, discarded %d torn tail bytes",
                session, store.recovered_records, store.recovered_truncated_bytes,
            )
            if not store.moves_resolved:
                _resolve_pending(store)
        return store


# ------------------------------------------------------------ move recovery
def _resolve_pending(store: SegmentStore) -> None:
    """Finish or roll back moves that were in flight when we crashed.

    Phase 1 (intent) is durable on the source. If the target shows a
    matching import record, the move became visible there, so write the
    source tombstone and commit. Otherwise the import never became durable
    (or was a torn tail the target just discarded), so write an abort and
    the whole pair stays in the source. Either way the pair is never in
    both sessions and never half-moved.

    Resolved at most once per store. Re-entry (a target session opened
    while we are resolving) is simply skipped: the store will be resolved
    on the next ``get_store`` or by the startup sweep.
    """
    if not store.begin_resolving():
        return
    try:
        for segno, meta in store.pending_intents():
            target_name = meta["to"]
            target = get_store(target_name)
            if target.import_evidence(
                store.name, segno, meta["l_sha1"], meta["r_sha1"]
            ):
                store.finalize_move(meta, segno)
                log.info(
                    "move recovery: session %r segment %d committed to %r",
                    store.name, segno, target_name,
                )
            else:
                store.abort_intent(segno)
                log.info(
                    "move recovery: session %r segment %d stayed here "
                    "(target %r has no matching import)",
                    store.name, segno, target_name,
                )
    finally:
        store.resolved()


def _resolve_all_sessions() -> None:
    """Settle every existing session right after start-up.

    Both sides of an interrupted move then reflect the same answer without
    waiting for a client to touch the other session.
    """
    try:
        names = sorted(os.listdir(DATA_DIR))
    except FileNotFoundError:
        return
    for name in names:
        if not _SESSION_RE.match(name):
            continue
        if not os.path.exists(os.path.join(DATA_DIR, name, "wal.log")):
            continue
        get_store(name)


@app.on_event("startup")
def _startup_recovery() -> None:
    """Settle every existing session before accepting requests."""
    _resolve_all_sessions()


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
    except NotMovedError as exc:
        raise HTTPException(
            409, f"{exc}; upload to the session that received the move",
            headers={"X-Segment-Status": "moved"},
        )
    except ConflictError as exc:
        raise HTTPException(409, str(exc))
    body = {"session": session, "track": track.upper(), "seq": seq}
    if result == "duplicate":
        return JSONResponse({**body, "status": "duplicate"}, status_code=200)
    return {**body, "status": "stored"}


# -------------------------------------------------------------------- move
class MoveRequest(BaseModel):
    target: str
    seq: int


MOVE_CRASH_PHASE = os.environ.get("MOVE_CRASH_PHASE", "")
_crash_move_phase: str | None = MOVE_CRASH_PHASE or None


def _move_crash_hook(phase: str, target: SegmentStore, source_name: str,
                     segno: int, left: bytes, right: bytes) -> None:
    """DEBUG ONLY: emulate a power cut at a given point of a move."""
    global _crash_move_phase
    if _crash_move_phase != phase:
        return
    _crash_move_phase = None
    if phase == "torn_import":
        # Only part of the target's atomic pair record reaches the disk.
        record = Wal.build_move_record(source_name, segno, left, right)
        target.wal.simulate_torn_append_record(record, cut=HEADER_SIZE + 7)
    log.warning("simulated move crash at phase %r, exiting", phase)
    os._exit(1)


def _do_move(source: SegmentStore, target: SegmentStore, segno: int):
    """Move one complete pair between sessions, crash-safely.

    The source intent (phase 1) is durable before the target import
    (phase 2, one atomic record), and the source tombstone (phase 3) is
    durable last. A crash between phases is resolved on restart by the
    start-up sweep: import present at the target -> commit the tombstone;
    import absent (or torn and discarded) -> abort, keep the pair here.
    """
    source_name, target_name = source.name, target.name
    with _move_lock:
        src_state = source.move_source_state(segno)
        if src_state["moved"]:
            if src_state["target"] != target_name:
                raise HTTPException(
                    409,
                    f"segment {segno} was already moved from {source_name!r} "
                    f"to {src_state['target']!r}",
                )
            tgt = target.target_state(segno)
            if tgt["imported_from"] == source_name:
                # Phases 1+2 are durable, phase 3 already committed earlier.
                return {"session": source_name, "target": target_name,
                        "seq": segno, "status": "already_moved",
                        "import": "duplicate"}
            raise HTTPException(
                409,
                f"segment {segno} is marked moved to {target_name!r} but the "
                f"target has no matching import",
            )
        _resolve_pending(target)
        _resolve_pending(source)
        src_state = source.move_source_state(segno)
        if not src_state["live_pair"]:
            raise HTTPException(
                409,
                f"session {source_name!r} has no complete L+R pair at "
                f"segment {segno}",
            )
        tgt_state = target.target_state(segno)
        if tgt_state["moved_out_to"]:
            raise HTTPException(
                409,
                f"segment {segno} was moved out of target {target_name!r} "
                f"to {tgt_state['moved_out_to']!r}",
            )
        if tgt_state["has_left"] or tgt_state["has_right"]:
            present = ",".join(
                name for name, ok in (("L", tgt_state["has_left"]),
                                      ("R", tgt_state["has_right"])) if ok
            )
            raise HTTPException(
                409,
                f"target {target_name!r} already has segment {segno} "
                f"({present}); move not started",
                headers={"X-Segment-Status": "conflict"},
            )

        left, right = source.export_pair(segno)
        l_sha1 = hashlib.sha1(left).hexdigest()
        r_sha1 = hashlib.sha1(right).hexdigest()
        source.begin_intent(target_name, segno)  # phase 1: digests pinned
        _move_crash_hook("after_intent", target, source_name, segno,
                         left, right)
        _move_crash_hook("torn_import", target, source_name, segno,
                         left, right)
        try:
            status = target.import_pair(source_name, segno, left, right)
        except MoveConflictError as exc:
            source.abort_intent(segno)
            raise HTTPException(
                409, f"{exc}; move not started",
                headers={"X-Segment-Status": "conflict"},
            ) from None
        _move_crash_hook("after_import", target, source_name, segno,
                         left, right)
        # Commit from the source side; the digests were pinned by the intent
        # and re-verified by import_pair (payloads may have been re-read).
        source.finalize_move({"to": target_name, "l_sha1": l_sha1,
                              "r_sha1": r_sha1}, segno)   # phase 3
    return {"session": source_name, "target": target_name, "seq": segno,
            "status": "moved", "import": status}


@app.post("/sessions/{source}/move")
def move_segment(source: str, req: MoveRequest):
    _valid_session(source)
    _valid_session(req.target)
    if source == req.target:
        raise HTTPException(400, "source and target must differ")
    if req.seq < 1:
        raise HTTPException(422, "segment numbers start at 1")
    with _stores_lock:
        src = get_store(source)
        tgt = get_store(req.target)
    try:
        result = _do_move(src, tgt, req.seq)
    except MoveSourceError as exc:
        raise HTTPException(409, str(exc)) from None
    log.info("move %r segment %d -> %r: %s (import %s)", source, req.seq,
             req.target, result["status"], result["import"])
    return result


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
        "moved": store.moved_info(),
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

    @app.post("/debug/move-crash")
    def debug_move_crash(phase: str):
        """Arm a power cut in the middle of the *next* move request.

        phase=after_intent  -- source intent durable, target untouched
        phase=after_import  -- target pair durable, source tombstone missing
        phase=torn_import   -- only a torn part of the target's pair record
        """
        global _crash_move_phase
        if phase not in ("after_intent", "after_import", "torn_import"):
            raise HTTPException(400, "unknown move crash phase")
        _crash_move_phase = phase
        return {"armed": phase}


# ------------------------------------------------------------------- page
@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
