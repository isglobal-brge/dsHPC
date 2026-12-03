"""Approved static staging runner; no inline interpreter text execution."""
import argparse
from pathlib import Path

import pandas as pd

parser = argparse.ArgumentParser()
parser.add_argument("--input", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()
frame = pd.read_csv(Path(args.input) / "data.csv")
frame.to_parquet(Path(args.output) / "data.parquet", index=False)
