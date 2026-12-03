#!/usr/bin/env python3
"""Local external-worker emulator. SIMULATED / NO HARDWARE CONFIDENTIALITY."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, sys.argv[1])  # Resource directory supplied by the R test harness.
import dshpc_delegation as d


def main():
    os.umask(0o077)
    request = d.json_load(sys.stdin.buffer.readline())
    root = Path(request["directory"])
    if request["mode"] == "trusted":
        payload = d.read_json(root / "private-request.json")
        output = root / "output"
        output.mkdir()
        run(payload, root / "input", output)
        receipt = d.trusted_result(d.read_json(root / "request.json"), request["controller_public"],
            d.private_key(request["signer_private"]), output, d.limits({}))
    else:
        session = d.SupervisorSession(d.read_json(root / "bundle" / "request.json"), request["controller_public"])
        print(json.dumps(dict(exchange_public=session.exchange_public,
                              signing_public=session.signing_public)), flush=True)
        session.receive_keys(d.json_load(sys.stdin.buffer.readline()))
        # Ordinary tmpfs/disk here does not protect from this host. A deployed
        # measured supervisor must provide protected memory/encrypted guest scratch.
        with tempfile.TemporaryDirectory(prefix="SIMULATED-PLAINTEXT-", dir=root) as scratch:
            scratch = Path(scratch)
            private = session.decrypt_inputs(root / "bundle", scratch / "input", 1024**2)
            declared = private["request"].get("runner_request", {}).get("inputs", {}).get("numbers", {})
            logical = Path(declared["path"]).name if declared else "numbers.json"
            payload = dict(parameters=private["request"]["parameters"],
                           input=private["inputs"][logical]["path"])
            (scratch / "output").mkdir()
            run(payload, scratch / "input", scratch / "output")
            receipt = session.seal_result(scratch / "output", root / "output", d.limits({}))
        session.keys = None
    d.atomic_write(root / "receipt.json", d.canonical(receipt))
    print(json.dumps({"receipt_ready": True}), flush=True)


def run(payload, inputs, output):
    # Computation gets argv paths only. Broker keys stay exclusively in supervisor.
    request_file = output.parent / "compute-request.json"
    payload = dict(payload, input=payload.get("input", str(inputs / "numbers.json")),
                   output=str(output / "result.json"))
    d.atomic_write(request_file, d.canonical(payload))
    subprocess.run([sys.executable, str(Path(__file__).with_name("tiny_runner.py")), str(request_file)],
                   env={"PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"},
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10, check=True)
    request_file.unlink()


if __name__ == "__main__":
    main()
