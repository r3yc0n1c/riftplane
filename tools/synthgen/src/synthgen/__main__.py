"""CLI entry point: python -m synthgen --seed 42 --out <dir> --count 50."""

from __future__ import annotations

import argparse
from pathlib import Path

from synthgen.generator import generate_corpus


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate a deterministic synthetic PDF corpus.")
    parser.add_argument("--seed", type=int, default=42, help="PRNG seed for deterministic output.")
    parser.add_argument("--out", type=Path, required=True, help="Output directory for PDFs and manifest.json.")
    parser.add_argument("--count", type=int, default=50, help="Number of PDFs to generate.")
    args = parser.parse_args(argv)
    generate_corpus(seed=args.seed, out_dir=args.out, count=args.count)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
