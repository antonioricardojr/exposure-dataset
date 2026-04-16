#!/usr/bin/env python3
"""Load the curated (final) Parquet output from the exposure pipeline.

Usage (from repo root):
  cd scripts && python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt && python load_parquet.py

Or pass a path:
  python load_parquet.py --path ../data/curated/exposure-output
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

# Repo root = parent of this script's directory (scripts/load_parquet.py -> project root)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PARQUET_ROOT = PROJECT_ROOT / "data" / "curated" / "exposure-output"


def main() -> None:
    parser = argparse.ArgumentParser(description="Read curated partitioned Parquet from data/curated/exposure-output")
    parser.add_argument(
        "--path",
        type=Path,
        default=DEFAULT_PARQUET_ROOT,
        help=f"Directory written by Spark (default: {DEFAULT_PARQUET_ROOT})",
    )
    parser.add_argument("--rows", type=int, default=50, help="Max rows to print")
    args = parser.parse_args()

    root: Path = args.path.resolve()
    if not root.is_dir():
        raise SystemExit(f"Not a directory: {root}\nRun the Spark curator so it creates curated Parquet under data/curated/exposure-output.")

    df = pd.read_parquet(root, engine="pyarrow")
    print(f"Rows: {len(df)}, columns: {list(df.columns)}\n")
    with pd.option_context("display.max_columns", None, "display.width", None, "display.max_colwidth", 50):
        print(df.head(args.rows).to_string())


if __name__ == "__main__":
    main()
