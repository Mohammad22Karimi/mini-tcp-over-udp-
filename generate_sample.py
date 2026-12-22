#!/usr/bin/env python3
"""Generate a deterministic 512,000-byte sample.bin test file."""

from __future__ import annotations

import argparse
import hashlib
import os
import random

DEFAULT_OUTPUT = "sample.bin"
DEFAULT_SIZE = 512_000
DEFAULT_SEED = 20260405


def generate_sample(output_path: str = DEFAULT_OUTPUT, size: int = DEFAULT_SIZE, seed: int = DEFAULT_SEED) -> str:
    """Write a deterministic binary file of ``size`` bytes and return its SHA-256 hex digest."""
    rng = random.Random(seed)
    data = rng.randbytes(size)
    parent = os.path.dirname(os.path.abspath(output_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output_path, "wb") as f:
        f.write(data)
    return hashlib.sha256(data).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate deterministic sample.bin for Mini-TCP tests.")
    parser.add_argument("-o", "--output", default=DEFAULT_OUTPUT, help="Output file path (default: sample.bin)")
    parser.add_argument("-s", "--size", type=int, default=DEFAULT_SIZE, help="File size in bytes (default: 512000)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="PRNG seed for deterministic bytes")
    args = parser.parse_args()

    digest = generate_sample(args.output, args.size, args.seed)
    print(f"Generated {args.output} ({args.size} bytes, sha256={digest})")


if __name__ == "__main__":
    main()
