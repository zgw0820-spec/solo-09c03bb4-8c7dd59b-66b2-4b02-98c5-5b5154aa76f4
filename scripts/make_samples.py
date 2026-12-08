#!/usr/bin/env python3
"""Generate sample PCM segments for both tracks (stdlib only).

L track: a simple melody (sine notes, one per segment).
R track: harmony a perfect fourth lower with a soft tremolo, so the two
channels are clearly distinguishable when played as stereo.

Output: samples/L/000001.pcm ... samples/R/000012.pcm
Format: 16000 Hz, 16-bit little-endian mono, 1 second per segment.
"""

import math
import os
import struct
import sys

SAMPLE_RATE = 16000
SEGMENT_SECONDS = 1.0
N_SEGMENTS = 12
OUT_DIR = sys.argv[1] if len(sys.argv) > 1 else "samples"

# A minor-ish melody, one note per segment (Hz). 0 = short rest.
MELODY = [440.0, 523.25, 587.33, 659.25, 783.99, 659.25,
          587.33, 523.25, 440.0, 392.0, 440.0, 0.0]


def tone(freq: float, seconds: float, tremolo: bool = False) -> bytes:
    n = int(SAMPLE_RATE * seconds)
    out = bytearray()
    attack = int(0.02 * SAMPLE_RATE)
    release = int(0.08 * SAMPLE_RATE)
    for i in range(n):
        env = 1.0
        if i < attack:
            env = i / attack
        elif i > n - release:
            env = max(0.0, (n - i) / release)
        amp = 0.55
        if tremolo:
            amp *= 0.8 + 0.2 * math.sin(2 * math.pi * 5.0 * i / SAMPLE_RATE)
        sample = amp * env * math.sin(2 * math.pi * freq * i / SAMPLE_RATE)
        out += struct.pack("<h", int(sample * 32767))
    return bytes(out)


def main() -> None:
    for track in ("L", "R"):
        os.makedirs(os.path.join(OUT_DIR, track), exist_ok=True)
    for idx, freq in enumerate(MELODY, start=1):
        left = tone(freq, SEGMENT_SECONDS) if freq else bytes(int(SAMPLE_RATE * SEGMENT_SECONDS) * 2)
        harmony = freq * (3.0 / 4.0) if freq else 0.0  # perfect fourth below
        right = tone(harmony, SEGMENT_SECONDS, tremolo=True) if harmony else bytes(int(SAMPLE_RATE * SEGMENT_SECONDS) * 2)
        name = f"{idx:06d}.pcm"
        with open(os.path.join(OUT_DIR, "L", name), "wb") as f:
            f.write(left)
        with open(os.path.join(OUT_DIR, "R", name), "wb") as f:
            f.write(right)
    print(f"wrote {N_SEGMENTS} segments x 2 tracks to {OUT_DIR}/{{L,R}} "
          f"({SAMPLE_RATE} Hz, 16-bit, {SEGMENT_SECONDS}s each)")


if __name__ == "__main__":
    main()
