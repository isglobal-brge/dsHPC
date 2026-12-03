#!/usr/bin/env python3
"""CLI-only Docker stub for synthetic tests. Provides NO isolation."""
import importlib.util
import json
import os
from pathlib import Path
import sys
import traceback

def record_error(kind, error, tb):
    destination = os.environ.get("DSHPC_OUTPUT_DIR")
    if destination:
        Path(destination, "stub-error.txt").write_text("".join(traceback.format_exception(kind, error, tb)))
sys.excepthook = record_error

args = sys.argv[1:]
if args[:2] == ["rm", "--force"]:
    raise SystemExit(0)
assert args.pop(0) == "run"
env = dict(os.environ)
entrypoint = None
while args and args[0].startswith("-"):
    flag = args.pop(0)
    if flag in ("--rm", "--read-only"):
        continue
    if flag.startswith("--cap-drop=") or flag.startswith("--security-opt="):
        continue
    value = args.pop(0)
    if flag == "--entrypoint":
        entrypoint = value
    elif flag == "--network":
        assert value == "none"
    elif flag == "--env":
        name, value = value.split("=", 1)
        env[name] = value
    else:
        assert flag in ("--pids-limit", "--tmpfs", "--user", "-v", "-w", "--gpus", "--name", "--stop-timeout")
image = args.pop(0)
assert "@sha256:" in image
assert entrypoint
adapter = Path(args.pop(0))
assert adapter.name == "pipeline_runner.py"
manifest = Path(args[args.index("--manifest") + 1])
os.environ.update(env)
spec = importlib.util.spec_from_file_location("pipeline_adapter", adapter)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
if json.loads(manifest.read_text())["kind"] == "monai":
    original = module.map_argv
    def synthetic_map(*values, **kwargs):
        return original(*values, **kwargs, manifest_directory=manifest.parent / "bundle")
    module.map_argv = synthetic_map
sys.argv = [str(adapter), *args]
status = module.main()
if status == 0:
    # Unit CLI diagnostics are not declared production outputs.
    output = Path(args[args.index("--output") + 1])
    (output / "stub-cli.json").unlink(missing_ok=True)
raise SystemExit(status)
