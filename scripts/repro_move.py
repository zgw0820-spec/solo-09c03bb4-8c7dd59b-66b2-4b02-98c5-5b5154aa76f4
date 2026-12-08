#!/usr/bin/env python3
"""End-to-end checks for segment moves (stdlib only, no pytest needed).

Prerequisites: the service is running (docker compose up -d --build) and
ENABLE_DEBUG_CRASH=1 for the crash cases (the compose file sets it).

Examples:
  python3 scripts/repro_move.py concurrency          # two tracks of the
                                                     # same number hit one
                                                     # target concurrently
  python3 scripts/repro_move.py crash --phase after_intent
  python3 scripts/repro_move.py crash --phase after_import
  python3 scripts/repro_move.py crash --phase torn_import
  python3 scripts/repro_move.py all

The crash cases expect the container to die mid-request; if the server is
started without a restart policy, start it again before asking for status
(add --restart-cmd 'docker compose start app').
"""

import argparse
import concurrent.futures
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

SAMPLES = os.path.join(os.path.dirname(__file__), "..", "samples")


def call(base, method, path, data=None, js=None, timeout=10):
    headers = {"Content-Type": "application/json"} if js else {}
    body = json.dumps(js).encode() if js else data
    req = urllib.request.Request(base + path, data=body, method=method,
                                 headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except Exception as e:  # noqa: BLE001 - connection drop = crash fired
        return None, repr(e).encode()


def status(base, session):
    code, body = call(base, "GET", f"/sessions/{session}/status")
    return json.loads(body) if code == 200 else None


def segment(track, seq):
    path = os.path.join(SAMPLES, track, f"{seq:06d}.pcm")
    with open(path, "rb") as f:
        return f.read()


def upload(base, session, track, seq):
    return call(base, "POST", f"/sessions/{session}/segments/{track}/{seq}",
                data=segment(track, seq))


def wait_down(base, timeout=20):
    """Crash cases: wait until the armed crack has actually killed the
    server, so the following status calls do not race the exit."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if status(base, "probe") is None:
            return True
        time.sleep(0.3)
    return False


def wait_up(base, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if status(base, "probe") is not None:
            return True
        time.sleep(0.5)
    return False


# --------------------------------------------------------------- scenarios
def case_target_concurrent(base, seq=None):
    """Two simultaneous uploads of the SAME number into one target.

    With the lock guarding append+index, one upload wins the segment and
    the other is a duplicate or conflict -- never a lost record. Then a
    move onto that number must report a conflict without touching either
    session.
    """
    tmp = "tmp-conc"
    real = "real-conc"
    seq = seq or 5
    for track in ("L", "R"):
        upload(base, tmp, track, seq)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(upload, base, real, track, seq)
                   for track in ("L", "R")]
        results = [f.result() for f in futures]
    codes = sorted(code for code, _ in results)
    print(f"concurrent same-number uploads -> {codes}")
    left = status(base, real)["tracks"]
    print(f"target after concurrent uploads: L={left['L']} R={left['R']}")
    code, body = call(base, "POST", f"/sessions/{tmp}/move",
                      js={"target": real, "seq": seq})
    print(f"move onto occupied number -> {code} {body.decode()}")
    tmp_tracks = status(base, tmp)["tracks"]
    real_tracks = status(base, real)["tracks"]
    print(f"source keeps pair: L={tmp_tracks['L']} R={tmp_tracks['R']}")
    print(f"target unchanged:  L={real_tracks['L']} R={real_tracks['R']}")
    for track in ("L", "R"):
        code2, body2 = upload(base, real, track, seq)
        print(f"repeat upload {track}:{seq} -> {code2} {body2.decode()[:60]}")
    ok = (code == 409 and seq in tmp_tracks["L"] and seq in tmp_tracks["R"])
    ok = ok and tmp_st_moved(status(base, tmp)) is False
    return ok


def tmp_st_moved(st):
    return bool(st and st.get("moved"))


def case_crash(base, phase, restart_cmd=None):
    src = f"tmp-crash-{phase}"
    dst = f"real-crash-{phase}"
    seq = 6
    for track in ("L", "R"):
        upload(base, src, track, seq)
        upload(base, dst, track, 1)
    call(base, "POST", f"/debug/move-crash?phase={phase}")
    print(f"armed crash phase={phase}; posting move ...")
    call(base, "POST", f"/sessions/{src}/move", js={"target": dst, "seq": seq},
         timeout=5)
    print("request dropped (expected: process died mid-move)")
    wait_down(base)
    if restart_cmd:
        subprocess.run(restart_cmd, shell=True, check=False)
    if not wait_up(base):
        print("  server did not come back; pass --restart-cmd")
        return False
    src_st, dst_st = status(base, src), status(base, dst)
    in_src = seq in src_st["tracks"]["L"] and seq in src_st["tracks"]["R"]
    in_dst = seq in dst_st["tracks"]["L"] and seq in dst_st["tracks"]["R"]
    consistent = in_src != in_dst
    print(f"after restart: src-pair={in_src} dst-pair={in_dst} "
          f"-> {'CONVERGED' if consistent else 'INCONSISTENT'}")
    print(f"  {src}: L={src_st['tracks']['L']} R={src_st['tracks']['R']} "
          f"moved={src_st['moved']}")
    print(f"  {dst}: L={dst_st['tracks']['L']} R={dst_st['tracks']['R']}")
    if in_dst:
        code, _ = call(base, "GET", f"/sessions/{dst}/mix?start=1")
        print(f"  target mix from 1: HTTP {code}")
    else:
        code, _ = call(base, "GET", f"/sessions/{src}/mix?start={seq}")
        print(f"  source mix from {seq}: HTTP {code}")
    return consistent


def case_dedupe(base):
    """Re-upload keeps the original dedupe rule in both sessions."""
    tmp = "tmp-dedupe"
    real = "real-dedupe"
    seq = 7
    for track in ("L", "R"):
        upload(base, tmp, track, seq)
    code, body = call(base, "POST", f"/sessions/{tmp}/move",
                      js={"target": real, "seq": seq})
    print("move ->", code, body.decode())
    for track in ("L", "R"):
        code, body = upload(base, real, track, seq)
        print(f"  re-upload {track}:{seq} -> {code} {body.decode()}")
    code, body = upload(base, tmp, "L", seq)
    print(f"  upload to source {seq} -> {code} {body.decode()}")
    return code == 409


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    ap.add_argument("--restart-cmd", default="docker compose start app",
                    help="run after the simulated crash; pass '' when the "
                         "server itself is restarted separately")
    ap.add_argument("--phase", default="after_import",
                    choices=["after_intent", "after_import", "torn_import"])
    ap.add_argument("action", choices=["concurrency", "crash", "dedupe", "all"])
    args = ap.parse_args()

    ok = True
    if args.action in ("concurrency", "all"):
        ok &= case_target_concurrent(args.base)
    if args.action in ("dedupe", "all"):
        ok &= case_dedupe(args.base)
    if args.action in ("crash", "all"):
        phases = (["after_intent", "after_import", "torn_import"]
                  if args.action == "all" else [args.phase])
        for phase in phases:
            ok &= case_crash(args.base, phase, args.restart_cmd)
    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
