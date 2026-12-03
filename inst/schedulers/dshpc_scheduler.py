#!/usr/bin/env python3
"""Optional external-backend adapters. Standard library only; see README.md.

stdout is the dsHPC control protocol, never raw scheduler diagnostics. Unknown
status, missing accounting, malformed replies and control failures exit nonzero;
the dsHPC worker retains the running/cancellation-requested state in those cases.
"""
import argparse
import json
import math
import os
from pathlib import Path
import re
import selectors
import signal
import stat
import subprocess
import sys
import time
import xml.etree.ElementTree as ET


class AdapterError(Exception):
    pass


SCHEDULERS = ("pbs", "torque", "sge", "lsf", "htcondor", "aws_batch")
COMMANDS = {
    "pbs": ("qsub", "qstat", "qdel"),
    "torque": ("qsub", "qstat", "qdel"),
    "sge": ("qsub", "qstat", "qacct", "qdel"),
    "lsf": ("bsub", "bjobs", "bkill"),
    "htcondor": ("condor_submit", "condor_q", "condor_history", "condor_rm"),
    "aws_batch": ("aws",),
}
FIELDS = {"schema_version", "scheduler", "commands", "environment", "queue", "project",
          "parallel_environment", "memory_resource", "gpu_resource", "gpu_per_slot",
          "region", "profile", "job_definition", "image_digest", "network_isolation_confirmed"}
CANCEL_REASON = "dsHPC cancellation requested"


def fail(message="Scheduler reply was unavailable or invalid"):
    raise AdapterError(message)


def scalar(value, pattern=None):
    if not isinstance(value, str) or not value or len(value) > 4096 or any(c in value for c in "\r\n\0"):
        fail("Invalid administrator setting")
    if pattern and not re.fullmatch(pattern, value):
        fail("Invalid administrator setting")
    return value


def integer(value, minimum=0):
    if isinstance(value, bool) or not re.fullmatch(r"-?\d+", str(value)):
        fail("Invalid integer in scheduler contract")
    number = int(value)
    if not minimum <= number <= 2147483647:
        fail("Integer outside scheduler contract bounds")
    return number


def positive_seconds(value):
    try:
        number = float(value)
    except (ValueError, TypeError):
        fail("Invalid execution timeout")
    if not math.isfinite(number) or not 0 < number <= 2147483647:
        fail("Invalid execution timeout")
    return int(number) if number.is_integer() else number


def strict_json(value):
    def pairs(items):
        result = {}
        for key, item in items:
            if key in result:
                fail("Duplicate JSON field")
            result[key] = item
        return result
    try:
        return json.loads(value, object_pairs_hook=pairs,
                          parse_constant=lambda _: fail("Non-finite JSON value"))
    except (ValueError, TypeError):
        fail()


def load_config(path, scheduler):
    path = Path(path)
    if not path.is_absolute():
        fail("Configuration path must be absolute")
    # Pin a regular file descriptor; do not follow a last-component symlink.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > 65536 or info.st_mode & 0o022:
            fail("Configuration must be a bounded administrator-owned file without group/world write access")
        raw = os.read(fd, 65537)
    finally:
        os.close(fd)
    cfg = strict_json(raw)
    if not isinstance(cfg, dict) or set(cfg) - FIELDS or type(cfg.get("schema_version")) is not int or cfg["schema_version"] != 1:
        fail("Unsupported scheduler configuration")
    if cfg.get("scheduler") != scheduler:
        fail("Scheduler configuration mismatch")
    commands = cfg.get("commands", {})
    if not isinstance(commands, dict) or set(commands) - set(COMMANDS[scheduler]):
        fail("Invalid scheduler commands")
    for command in commands.values():
        scalar(command)
    environment = cfg.get("environment", {})
    if not isinstance(environment, dict) or len(environment) > 32:
        fail("Invalid scheduler environment")
    for key, value in environment.items():
        scalar(key, r"[A-Za-z_][A-Za-z0-9_]*")
        if key.startswith("DSHPC_"):
            fail("Scheduler environment cannot override dsHPC contract")
        scalar(value)
    for key in ("queue", "project", "parallel_environment", "memory_resource", "gpu_resource", "region", "profile"):
        if key in cfg:
            scalar(cfg[key], r"[A-Za-z0-9][A-Za-z0-9_.:@/-]*")
    if "gpu_per_slot" in cfg and type(cfg["gpu_per_slot"]) is not bool:
        fail("gpu_per_slot must be boolean")
    if scheduler == "aws_batch":
        scalar(cfg.get("queue"))
        scalar(cfg.get("region"))
        scalar(cfg.get("job_definition"), r"[A-Za-z0-9_:/.-]+:[1-9][0-9]*")
        scalar(cfg.get("image_digest"), r"sha256:[0-9a-f]{64}")
        if cfg.get("network_isolation_confirmed") is not True:
            fail("AWS Batch requires administrator-confirmed workload network isolation")
    return cfg


class Control:
    def __init__(self, cfg):
        self.cfg = cfg
        try:
            seconds = float(os.environ.get("DSHPC_BACKEND_COMMAND_TIMEOUT_SECS", "10"))
        except ValueError:
            fail("Invalid control timeout")
        if not math.isfinite(seconds) or seconds <= 0:
            fail("Invalid control timeout")
        self.deadline = time.monotonic() + seconds
        self.limit = integer(os.environ.get("DSHPC_BACKEND_MAX_OUTPUT_BYTES", "65536"), 1)
        self.used = 0

    def run(self, name, args, allow_failure=False):
        command = self.cfg.get("commands", {}).get(name, name)
        env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_CTYPE", "TZ") if key in os.environ}
        env.update(self.cfg.get("environment", {}))
        env["LC_ALL"] = "C"
        env["AWS_PAGER"] = ""
        env["AWS_CLI_AUTO_PROMPT"] = "off"
        if time.monotonic() >= self.deadline:
            fail("Scheduler control timeout")
        with subprocess.Popen([command] + args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, env=env, start_new_session=True) as proc:
            result = {"stdout": bytearray(), "stderr": bytearray()}
            selector = selectors.DefaultSelector()
            try:
                for stream, key in ((proc.stdout, "stdout"), (proc.stderr, "stderr")):
                    os.set_blocking(stream.fileno(), False)
                    selector.register(stream, selectors.EVENT_READ, key)
                while selector.get_map() or proc.poll() is None:
                    remaining = self.deadline - time.monotonic()
                    if remaining <= 0:
                        fail("Scheduler control timeout")
                    for key, _ in selector.select(min(remaining, 0.05)):
                        data = os.read(key.fileobj.fileno(), 8192)
                        if not data:
                            selector.unregister(key.fileobj)
                            continue
                        self.used += len(data)
                        if self.used > self.limit:
                            fail("Scheduler control output limit exceeded")
                        result[key.data].extend(data)
                code = proc.wait(timeout=max(0.001, self.deadline - time.monotonic()))
            finally:
                selector.close()
                # Kill the whole scheduler helper group, including descendants
                # that retained pipes, on both ordinary and exceptional paths.
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait(timeout=1)
        if code and not allow_failure:
            fail("Scheduler control command failed")
        try:
            text = bytes(result["stdout"]).decode("utf-8", errors="strict").strip()
        except UnicodeDecodeError:
            fail()
        return code, text


def resources():
    env = os.environ
    result = {"cpus": integer(env.get("DSHPC_CPU_SLOTS", ""), 1),
              "memory": integer(env.get("DSHPC_MEMORY_MB", ""), 1),
              "gpus": integer(env.get("DSHPC_GPUS_REQUESTED", "0")),
              "seconds": positive_seconds(env.get("DSHPC_TIMEOUT_SECS", ""))}
    for field, key in (("script", "DSHPC_STEP_SCRIPT"), ("directory", "DSHPC_STEP_DIR"),
                       ("local_directory", "DSHPC_LOCAL_STEP_DIR")):
        path = scalar(env.get(key))
        if not path.startswith("/") or ".." in Path(path).parts:
            fail("Scheduler paths must be absolute")
        result[field] = path
    # Opaque identifiers only; never parameters or patient labels in scheduler
    # job names. Hashing also satisfies Torque's historical 15-character limit.
    import hashlib
    identity = scalar(env.get("DSHPC_JOB_ID")) + ":" + str(integer(env.get("DSHPC_STEP_INDEX", ""), 1))
    result["name"] = "ds" + hashlib.sha256(identity.encode()).hexdigest()[:13]
    return result


def walltime(seconds):
    seconds = math.ceil(seconds)
    return f"{seconds // 3600:02d}:{seconds // 60 % 60:02d}:{seconds % 60:02d}"


def private_file(path, content, mode=0o770):
    # A fresh inode avoids following symlinks or overwriting hardlinked files
    # left by an interrupted earlier attempt. The step directory is owned by
    # the controller, outside the runner's writable output mount.
    import tempfile
    fd, temporary = tempfile.mkstemp(prefix=".scheduler-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w") as stream:
            stream.write(content)
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def bounded_script(r):
    import shlex
    result = dict(r)
    path = Path(r["local_directory"]) / "scheduler-run.sh"
    argv = ["/usr/bin/timeout", "--kill-after=5", str(r["seconds"]), "/bin/sh", r["script"]]
    private_file(path, "#!/bin/sh\numask 077\nexec " + shlex.join(argv) + "\n")
    result["script"] = str(Path(r["directory"]) / "scheduler-run.sh")
    return result


def identifier(value, scheduler):
    patterns = {"pbs": r"[0-9]+(?:\.[A-Za-z0-9][A-Za-z0-9_.-]*)?",
                "torque": r"[0-9]+(?:\.[A-Za-z0-9][A-Za-z0-9_.-]*)?",
                "sge": r"[0-9]+", "lsf": r"[0-9]+", "htcondor": r"[0-9]+\.0",
                "aws_batch": r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"}
    if not isinstance(value, str) or len(value) > 256 or not re.fullmatch(patterns[scheduler], value):
        fail("Invalid scheduler job identifier")
    return value


def terminal(exit_code):
    number = integer(exit_code, -2147483647)
    return f"SUCCEEDED 0" if number == 0 else f"FAILED {number}"


def pbs_submit(control, cfg, r):
    args = ["-N", r["name"], "-o", "/dev/null", "-e", "/dev/null", "-m", "n", "-r", "n", "-S", "/bin/sh",
            "-l", "walltime=" + walltime(r["seconds"])]
    if cfg["scheduler"] == "pbs":
        resource = f"select=1:ncpus={r['cpus']}:mem={r['memory']}mb"
        if r["gpus"]:
            resource += f":ngpus={r['gpus']}"
        args += ["-l", resource]
    else:
        resource = f"nodes=1:ppn={r['cpus']}"
        if r["gpus"]:
            resource += f":gpus={r['gpus']}"
        args += ["-l", resource, "-l", f"mem={r['memory']}mb"]
    for key, flag in (("queue", "-q"), ("project", "-A")):
        if key in cfg:
            args += [flag, cfg[key]]
    return identifier(control.run("qsub", args + [r["script"]])[1], cfg["scheduler"])


def pbs_status(control, cfg, job_id):
    args = ["-f"] + (["-x"] if cfg["scheduler"] == "pbs" else []) + [job_id]
    text = control.run("qstat", args)[1]
    ids = re.findall(r"^\s*Job Id:\s*(\S+)\s*$", text, re.M)
    if ids != [job_id]:
        fail()
    states = re.findall(r"^\s*job_state\s*=\s*(\S+)\s*$", text, re.M)
    if len(states) != 1:
        fail()
    if states[0] in ("Q", "H", "W", "T"):
        return "PENDING"
    if states[0] in ("R", "E", "S", "B"):
        return "RUNNING"
    if states[0] in ("F", "C"):
        codes = re.findall(r"^\s*[Ee]xit_status\s*=\s*(-?\d+)\s*$", text, re.M)
        if len(codes) == 1:
            return terminal(codes[0])
    fail()


def sge_submit(control, cfg, r):
    if r["cpus"] > 1 and "parallel_environment" not in cfg:
        fail("SGE requires a single-host parallel environment for multiple CPU slots")
    # h_vmem is an enforced per-slot limit; preserve total memory by rounding up.
    per_slot = math.ceil(r["memory"] / r["cpus"])
    args = ["-terse", "-N", r["name"], "-o", "/dev/null", "-e", "/dev/null", "-m", "n", "-S", "/bin/sh",
            "-r", "n", "-wd", r["directory"], "-l", "h_rt=" + walltime(r["seconds"]),
            "-l", f"h_vmem={per_slot}M"]
    if "memory_resource" in cfg and cfg["memory_resource"] != "h_vmem":
        args += ["-l", f"{cfg['memory_resource']}={per_slot}M"]
    if "parallel_environment" in cfg:
        args += ["-pe", cfg["parallel_environment"], str(r["cpus"])]
    if r["gpus"]:
        if "gpu_resource" not in cfg:
            fail("SGE GPU requests require an administrator-defined consumable resource")
        gpus = math.ceil(r["gpus"] / r["cpus"]) if cfg.get("gpu_per_slot", False) else r["gpus"]
        args += ["-l", f"{cfg['gpu_resource']}={gpus}"]
    for key, flag in (("queue", "-q"), ("project", "-P")):
        if key in cfg:
            args += [flag, cfg[key]]
    return identifier(control.run("qsub", args + [r["script"]])[1], "sge")


def sge_status(control, cfg, job_id):
    text = control.run("qstat", ["-xml", "-s", "prsh"])[1]
    if "<!DOCTYPE" in text.upper() or "<!ENTITY" in text.upper():
        fail()
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        fail()
    if root.tag != "job_info":
        fail()
    matches = [row for row in root.iter("job_list") if row.findtext("JB_job_number") == job_id]
    if len(matches) > 1:
        fail()
    if matches:
        state = matches[0].findtext("state")
        if state and re.fullmatch(r"[rRtTsS]+", state):
            return "RUNNING"
        if state and re.fullmatch(r"[hqwR]+", state):
            return "PENDING"
        # Error/deleting states are not terminal proof; qacct must confirm.
        fail()
    text = control.run("qacct", ["-j", job_id])[1]
    records = [part for part in re.split(r"(?m)^=+\s*$", text) if part.strip()]
    if len(records) != 1:
        fail()
    values = {}
    for line in records[0].splitlines():
        parts = line.split(None, 1)
        if len(parts) == 2:
            if parts[0] in values:
                fail()
            values[parts[0]] = parts[1].strip()
    if values.get("jobnumber") != job_id or values.get("taskid", "undefined") not in ("undefined", "0"):
        fail()
    failed = integer(values.get("failed", "").split()[0]) if values.get("failed") else fail()
    code = integer(values.get("exit_status", ""))
    return "FAILED 1" if failed else terminal(code)


def lsf_submit(control, cfg, r):
    args = ["-J", r["name"], "-o", "/dev/null", "-e", "/dev/null", "-env", "none",
            "-cwd", r["directory"], "-n", str(r["cpus"]), "-M", f"{r['memory']}MB",
            "-R", f"span[hosts=1] rusage[mem={r['memory']}MB/job]",
            "-W", str(math.ceil(r["seconds"] / 60))]
    if r["gpus"]:
        args += ["-gpu", f"num={r['gpus']}:mode=exclusive_process"]
    for key, flag in (("queue", "-q"), ("project", "-P")):
        if key in cfg:
            args += [flag, cfg[key]]
    # bsub's command is interpreted by a job shell. Shell-quote this fixed
    # executable path explicitly even though the control invocation is argv.
    import shlex
    text = control.run("bsub", args + ["/bin/sh", shlex.quote(r["script"])])[1]
    match = re.fullmatch(r"Job <([0-9]+)> is submitted to (?:default )?queue <[^<>\r\n]+>\.", text)
    if not match:
        fail()
    return match.group(1)


def lsf_status(control, cfg, job_id):
    text = control.run("bjobs", ["-a", "-noheader", "-o", "jobid stat exit_code delimiter='|'", job_id])[1]
    fields = [part.strip() for part in text.split("|")]
    if len(fields) != 3 or fields[0] != job_id:
        fail()
    state, code = fields[1:]
    if state in ("PEND", "PSUSP", "WAIT"):
        return "PENDING"
    if state in ("RUN", "USUSP", "SSUSP"):
        return "RUNNING"
    if state == "DONE" and code in ("0", "-"):
        return "SUCCEEDED 0"
    if state == "EXIT":
        return "FAILED 1" if code in ("0", "-") else terminal(code)
    fail()


def condor_quote(path):
    # Submit-language expansion is separate from shell escaping. Reject macros
    # and syntax separators instead of permitting a path to change the contract.
    if any(c in path for c in '$"\\\r\n'):
        fail("HTCondor path contains unsupported submit-language characters")
    return '"' + path + '"'


def condor_submit(control, cfg, r):
    lines = ["universe = vanilla", "executable = " + condor_quote(r["script"]),
             "initialdir = " + condor_quote(r["directory"]), "getenv = false",
             "should_transfer_files = NO", "notification = Never", "output = /dev/null",
             "error = /dev/null", "log = " + condor_quote(r["directory"] + "/condor-events.log"),
             f"request_cpus = {r['cpus']}", f"request_memory = {r['memory']}MB",
             f"request_gpus = {r['gpus']}",
             f"periodic_remove = (JobStatus == 2) && (time() - JobCurrentStartDate >= {r['seconds']})",
             "queue 1"]
    path = Path(r["local_directory"]) / "scheduler-submit.condor"
    private_file(path, "\n".join(lines) + "\n", mode=0o600)
    text = control.run("condor_submit", ["-terse", str(path)])[1]
    match = re.fullmatch(r"([0-9]+\.0)(?:\s+-\s+\1)?", text)
    if not match:
        fail()
    return match.group(1)


def condor_status(control, cfg, job_id):
    args = [job_id, "-json", "-attributes", "ClusterId,ProcId,JobStatus,ExitCode,ExitBySignal,ExitSignal"]
    rows = strict_json(control.run("condor_q", args)[1])
    historical = rows == []
    if historical:
        rows = strict_json(control.run("condor_history", args + ["-match", "1"])[1])
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        fail()
    row = rows[0]
    if f"{integer(row.get('ClusterId'))}.{integer(row.get('ProcId'))}" != job_id:
        fail()
    state = integer(row.get("JobStatus"))
    if state in (1, 5):
        return "PENDING"
    if state in (2, 6, 7):
        return "RUNNING"
    if state == 3:
        # Live state 3 is REMOVING, not proof the execution has stopped.
        return "CANCELLED 143" if historical else "RUNNING"
    if state == 4:
        if row.get("ExitBySignal") is True:
            return f"FAILED {128 + integer(row.get('ExitSignal'), 1)}"
        if row.get("ExitBySignal") is False:
            return terminal(row.get("ExitCode"))
    fail()


def aws_args(cfg, args):
    prefix = ["--region", cfg["region"], "--output", "json", "--no-cli-pager", "--no-cli-auto-prompt"]
    if "profile" in cfg:
        prefix += ["--profile", cfg["profile"]]
    return prefix + ["batch"] + args


def aws_submit(control, cfg, r):
    # A revisioned definition prevents mutable names, and the image check also
    # catches accidentally changing an approved definition during configuration.
    response = strict_json(control.run("aws", aws_args(cfg, ["describe-job-definitions",
        "--job-definitions", cfg["job_definition"]]))[1])
    rows = response.get("jobDefinitions") if isinstance(response, dict) else None
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        fail("Pinned AWS job definition was unavailable")
    definition = rows[0]
    arn = definition.get("jobDefinitionArn", "")
    name = f"{definition.get('jobDefinitionName')}:{definition.get('revision')}"
    container = definition.get("containerProperties", {})
    if cfg["job_definition"] not in (arn, name) or definition.get("status") != "ACTIVE" or definition.get("type") != "container":
        fail("Pinned AWS job definition mismatch")
    if not isinstance(container, dict) or not str(container.get("image", "")).endswith("@" + cfg["image_digest"]):
        fail("AWS job definition must use the approved image digest")
    if container.get("privileged", False) is not False:
        fail("Privileged AWS job definitions are refused")
    base_resources = container.get("resourceRequirements", [])
    if not isinstance(base_resources, list):
        fail("Invalid AWS job definition resources")
    if not r["gpus"] and any(isinstance(item, dict) and item.get("type") == "GPU" and
                             integer(item.get("value")) > 0 for item in base_resources):
        fail("A CPU-only job requires an AWS definition without a default GPU request")
    requirements = [{"type": "VCPU", "value": str(r["cpus"])},
                    {"type": "MEMORY", "value": str(r["memory"])}]
    if r["gpus"]:
        requirements.append({"type": "GPU", "value": str(r["gpus"])})
    request = {"jobName": r["name"], "jobQueue": cfg["queue"], "jobDefinition": cfg["job_definition"],
               "containerOverrides": {"command": ["/bin/sh", r["script"]], "resourceRequirements": requirements},
               "timeout": {"attemptDurationSeconds": max(60, math.ceil(r["seconds"]))}, "retryStrategy": {"attempts": 1}}
    response = strict_json(control.run("aws", aws_args(cfg,
        ["submit-job", "--cli-input-json", json.dumps(request, separators=(",", ":"))]))[1])
    return identifier(response.get("jobId") if isinstance(response, dict) else None, "aws_batch")


def aws_status(control, cfg, job_id):
    response = strict_json(control.run("aws", aws_args(cfg, ["describe-jobs", "--jobs", job_id]))[1])
    rows = response.get("jobs") if isinstance(response, dict) else None
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict) or rows[0].get("jobId") != job_id:
        fail()
    job = rows[0]
    state = job.get("status")
    if state in ("SUBMITTED", "PENDING", "RUNNABLE"):
        return "PENDING"
    if state in ("STARTING", "RUNNING"):
        return "RUNNING"
    if state == "SUCCEEDED":
        if integer(job.get("container", {}).get("exitCode")) == 0:
            return "SUCCEEDED 0"
        fail()
    if state == "FAILED":
        if job.get("statusReason") == CANCEL_REASON:
            return "CANCELLED 143"
        code = integer(job.get("container", {}).get("exitCode", 1))
        return f"FAILED {code or 1}"
    fail()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scheduler", required=True, choices=SCHEDULERS)
    parser.add_argument("--config", required=True)
    parser.add_argument("action", choices=("submit", "status", "cancel"))
    parser.add_argument("job_id", nargs="?")
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        cfg = load_config(args.config, args.scheduler)
        control = Control(cfg)
        family = "pbs" if args.scheduler == "torque" else "condor" if args.scheduler == "htcondor" else "aws" if args.scheduler == "aws_batch" else args.scheduler
        if args.action == "submit":
            if args.job_id is not None:
                fail("Submit does not accept a job identifier")
            print(globals()[family + "_submit"](control, cfg, bounded_script(resources())))
        else:
            job_id = identifier(args.job_id, args.scheduler)
            if args.action == "status":
                print(globals()[family + "_status"](control, cfg, job_id))
            elif args.scheduler == "aws_batch":
                control.run("aws", aws_args(cfg, ["terminate-job", "--job-id", job_id, "--reason", CANCEL_REASON]))
            else:
                command = {"pbs": "qdel", "torque": "qdel", "sge": "qdel", "lsf": "bkill", "htcondor": "condor_rm"}[args.scheduler]
                control.run(command, [job_id])
        return 0
    except (AdapterError, OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.SubprocessError):
        # Redact CLI output, local paths and potentially credential-bearing
        # exceptions. Administrators can run the relevant CLI out of band.
        print("dsHPC scheduler control failed; status remains unconfirmed.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
