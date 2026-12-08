#!/usr/bin/env python3
"""Move one complete L+R segment from the temp session to the real one.

Usage:
  python3 scripts/move_segment.py --seq 4
  python3 scripts/move_segment.py --seq 4 --source default --target correct

Exit code is 0 when the segment is (or already was) in the target, 2 when
the target already holds that segment number (the server answered 409 and
neither session changed).
"""

import argparse
import json
import sys
import urllib.error
import urllib.request


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    ap.add_argument("--source", default="default")
    ap.add_argument("--target", default="correct")
    ap.add_argument("--seq", type=int, required=True)
    args = ap.parse_args()

    url = f"{args.base}/sessions/{args.source}/move"
    req = urllib.request.Request(
        url,
        data=json.dumps({"target": args.target, "seq": args.seq}).encode(),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read())
            print(f"{resp.status} {json.dumps(body, ensure_ascii=False)}")
            return 0
    except urllib.error.HTTPError as e:
        print(f"{e.code} {e.read().decode()}", file=sys.stderr)
        return 2
    except urllib.error.URLError as e:
        print(f"request failed: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
