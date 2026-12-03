"""Fixed synthetic computation; no patient data, network, shell or logging."""
import json
from pathlib import Path
import sys

request = json.loads(Path(sys.argv[1]).read_text())
scale = request["parameters"]["scale"]
assert type(scale) is int and 1 <= scale <= 10
values = json.loads(Path(request["input"]).read_text())
assert isinstance(values, list) and all(type(value) is int for value in values)
Path(request["output"]).write_text(json.dumps({"sum": sum(values) * scale}))
