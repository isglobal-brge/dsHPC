#!/usr/bin/env python3
"""Bounded data-node test adapter. SIMULATED / NO HARDWARE CONFIDENTIALITY.

Transfers the requested job to a separate local worker directory/process, then
returns sealed/signed files. No real cloud resources or network are used.
"""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--policy", required=True)
    parser.add_argument("--identities", required=True)
    parser.add_argument("--module", required=True)
    args = parser.parse_args()
    sys.path.insert(0, args.module)
    import dshpc_delegation as d
    policy = d.read_json(args.policy)
    identities = Path(args.identities)
    controller_public = d.public(d.private_key(identities / "controller.pem"))
    step = Path(os.environ["DSHPC_LOCAL_STEP_DIR"])
    signed = d.read_json(step / "delegation-request.json")
    context = d.verify_signed(signed, controller_public)["context"]
    with tempfile.TemporaryDirectory(prefix="dshpc-external-emulation-") as temp:
        worker = Path(temp)
        broker = None
        if policy["mode"] == "trusted":
            private = d.read_json(step / "input" / "request.json")
            (worker / "input").mkdir()
            shutil.copyfile(private["inputs"]["numbers"]["path"], worker / "input" / "numbers.json")
            d.atomic_write(worker / "request.json", d.canonical(signed))
            d.atomic_write(worker / "private-request.json", d.canonical({"parameters": private["params"]}))
        else:
            bundle = step / ("sealed-" + context["attempt_id"])
            shutil.copytree(bundle, worker / "bundle")
            broker = d.Broker(policy["broker_directory"], policy)
        child = subprocess.Popen([sys.executable, str(Path(__file__).with_name("emulation_worker.py")), args.module],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env={"PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"})
        try:
            start = dict(directory=str(worker), mode=policy["mode"], controller_public=controller_public,
                         signer_private=str(identities / "supervisor.pem"))
            child.stdin.write(d.canonical(start) + b"\n")
            child.stdin.flush()
            if broker:
                keys = d.json_load(child.stdout.readline())
                authority = d.private_key(identities / "authority.pem")
                quote = d.sign(dict(warning=d.SIMULATED, context=context, issued_at=int(time.time()), debug=False,
                    image_digest=policy["image_digest"],
                    binding=d.key_binding(context, keys["exchange_public"], keys["signing_public"])), authority)
                envelope = broker.release(context["attempt_id"], dict(keys, quote=quote))
                child.stdin.write(d.canonical(envelope) + b"\n")
                child.stdin.flush()
            out, err = child.communicate(timeout=20)
            d.require(child.returncode == 0 and not err and d.json_load(out) == {"receipt_ready": True}, "test_worker_failed")
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate()
            if broker:
                broker.close()
        output = step / "output"
        output.mkdir(exist_ok=True)
        d.require(not list(output.iterdir()), "test_output_not_empty")
        for path in (worker / "output").iterdir():
            shutil.copyfile(path, output / path.name)
        shutil.copyfile(worker / "receipt.json", step / "delegation-result.json")
    print("external-" + context["job_id"])


if __name__ == "__main__":
    main()
