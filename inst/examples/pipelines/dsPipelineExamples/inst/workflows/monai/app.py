"""Synthetic MAP batch application; no MONAI models or patient data required."""
import csv
import json
import os
from pathlib import Path

request = json.loads(Path(os.environ["DSHPC_REQUEST_FILE"]).read_text())
with open(Path(os.environ["HOLOSCAN_INPUT_PATH"], "table")) as stream:
    values = [float(row["value"]) for row in csv.DictReader(stream)]
Path(os.environ["HOLOSCAN_OUTPUT_PATH"], "metrics.json").write_text(json.dumps({
    "rows": len(values), "total": sum(values) * request["params"]["scale"]}))
