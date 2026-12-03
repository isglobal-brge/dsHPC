#!/usr/bin/env python3
"""Synthetic scheduler CLI fixture. No scheduler/network installation needed."""
import json
import os
from pathlib import Path
import sys
import time

root = Path(__file__).parent
fixture = json.loads((root / "fixture.json").read_text())
name = Path(sys.argv[0]).name
args = sys.argv[1:]
if name == "aws":
    name = args[args.index("batch") + 1]
with (root / "calls.jsonl").open("a") as stream:
    stream.write(json.dumps({"command": name, "argv": args, "environment": dict(os.environ)}) + "\n")
reply = fixture[name]
if reply.get("sleep"):
    time.sleep(reply["sleep"])
if "repeat" in reply:
    sys.stdout.write("x" * reply["repeat"])
else:
    sys.stdout.write(reply.get("stdout", ""))
sys.stderr.write(reply.get("stderr", ""))
sys.exit(reply.get("code", 0))
