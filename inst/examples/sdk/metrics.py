"""Installed runner: private CSV input and JSON output; no client release."""
import argparse
import csv
import json
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--request", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()
request = json.loads(Path(args.request).read_text())
if request["schema_version"] != 1:
    raise ValueError("Unsupported request schema")
with Path(request["inputs"]["table"]["path"]).open() as stream:
    values = [float(row["value"]) for row in csv.DictReader(stream)]
result = {"total": sum(values) * request["params"]["scale"]}
Path(args.output, "metrics.json").write_text(json.dumps(result))
