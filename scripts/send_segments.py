#!/usr/bin/env python3
"""Send sample PCM segments to the ingest server (stdlib only).

Examples:
  python3 send_segments.py                          # send all, in order
  python3 send_segments.py --shuffle --delay 0.3    # out of order, slowly
  python3 send_segments.py --skip R:7               # leave R track of seg 7 out
  python3 send_segments.py --duplicate 3 --conflict 5
"""

import argparse
import os
import random
import sys
import time
import urllib.error
import urllib.request


def parse_skip(values):
    pairs = set()
    for v in values or []:
        track, _, seq = v.partition(":")
        pairs.add((track.upper(), int(seq)))
    return pairs


def post(base, session, track, seq, payload):
    url = f"{base}/sessions/{session}/segments/{track}/{seq}"
    req = urllib.request.Request(
        url, data=payload, method="POST",
        headers={"Content-Type": "application/octet-stream"},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    ap.add_argument("--session", default="default")
    ap.add_argument("--dir", default=os.path.join(os.path.dirname(__file__), "..", "samples"))
    ap.add_argument("--start", type=int, default=1)
    ap.add_argument("--end", type=int, default=12)
    ap.add_argument("--tracks", default="LR")
    ap.add_argument("--shuffle", action="store_true")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--delay", type=float, default=0.0)
    ap.add_argument("--skip", action="append", help="e.g. R:7 (repeatable)")
    ap.add_argument("--duplicate", type=int, metavar="SEQ",
                    help="resend this segment after the run (expect duplicate)")
    ap.add_argument("--conflict", type=int, metavar="SEQ",
                    help="send corrupted content for this segment (expect 409)")
    args = ap.parse_args()

    skip = parse_skip(args.skip)
    jobs = []
    for seq in range(args.start, args.end + 1):
        for track in ("L", "R"):
            if track in args.tracks and (track, seq) not in skip:
                jobs.append((track, seq))
    if args.shuffle:
        random.Random(args.seed).shuffle(jobs)

    counts = {}
    for track, seq in jobs:
        path = os.path.join(args.dir, track, f"{seq:06d}.pcm")
        with open(path, "rb") as f:
            payload = f.read()
        code, body = post(args.base, args.session, track, seq, payload)
        counts[code] = counts.get(code, 0) + 1
        print(f"{track}:{seq:<3} -> {code} {body[:80]}")
        if args.delay:
            time.sleep(args.delay)

    if args.duplicate:
        for track in ("L", "R"):
            path = os.path.join(args.dir, track, f"{args.duplicate:06d}.pcm")
            with open(path, "rb") as f:
                payload = f.read()
            code, body = post(args.base, args.session, track, args.duplicate, payload)
            print(f"resend {track}:{args.duplicate} -> {code} {body[:80]}")

    if args.conflict:
        path = os.path.join(args.dir, "L", f"{args.conflict:06d}.pcm")
        with open(path, "rb") as f:
            payload = bytearray(f.read())
        payload[100:108] = b"\xff" * 8  # same length, different content
        code, body = post(args.base, args.session, "L", args.conflict, bytes(payload))
        print(f"conflict L:{args.conflict} -> {code} {body[:80]}")

    print("status code counts:", dict(sorted(counts.items())))


if __name__ == "__main__":
    main()
