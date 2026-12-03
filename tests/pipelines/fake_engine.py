#!/usr/bin/env python3
"""Synthetic engine CLI; explicitly not an implementation of either engine."""
import csv
import json
import os
from pathlib import Path
import sys
import time

kind = "nextflow" if "nextflow" in Path(sys.argv[0]).name else "snakemake"
if sys.argv[1:] in (["-version"], ["--version"]):
    print("nextflow version 24.10.4 build 5934" if kind == "nextflow" else "8.29.1")
    raise SystemExit(0)
args = sys.argv[1:]
flag = "-params-file" if kind == "nextflow" else "--configfile"
config = json.loads(Path(args[args.index(flag) + 1]).read_text())["dshpc"]
if config["params"].get("sleep"):
    Path(config["output_dir"], "stub-started").write_text(str(os.getpid()))
    time.sleep(10)
if config["params"].get("internal_link"):
    Path("engine-input-link").symlink_to(config["inputs"]["table"]["path"])
with open(config["inputs"]["table"]["path"]) as stream:
    values = [float(row["value"]) for row in csv.DictReader(stream)]
Path(config["output_dir"], "metrics.json").write_text(json.dumps({
    "rows": len(values), "total": sum(values) * config["params"]["scale"]}))
Path(config["output_dir"], "stub-cli.json").write_text(json.dumps({
    "kind": kind, "argv": args, "offline": os.getenv("NXF_OFFLINE"),
    "params": config["params"], "engine_config":
        Path(args[args.index("-C") + 1].split(",")[-1]).read_text() if kind == "nextflow" else None}))
