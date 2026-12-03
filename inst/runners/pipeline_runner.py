"""Static, argv-only adapter for pinned domain workflows. No engine installer."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time


class Rejected(Exception):
    pass


class Cancelled(Exception):
    def __init__(self, signum):
        self.signum = signum


def regular(path):
    path = Path(path).absolute()
    if any(part.is_symlink() for part in (path, *path.parents)):
        raise Rejected("symbolic links are not allowed")
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise Rejected("expected a regular file with one link")
    return path


def sha256(path):
    digest = hashlib.sha256()
    with regular(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def load_json(path):
    path = regular(path)
    if path.stat().st_size > 16 * 1024 * 1024:
        raise Rejected("metadata size limit exceeded")
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def bundle_files(manifest, root):
    entries = manifest["bundle"]["files"]
    if not isinstance(entries, list) or not 1 <= len(entries) <= 1024:
        raise Rejected("invalid bundle manifest")
    names = [entry["file"] for entry in entries]
    if names != sorted(set(names)):
        raise Rejected("invalid bundle order")
    lines = []
    for entry in entries:
        name = entry["file"]
        if (not re.fullmatch(r"[A-Za-z0-9_./-]+", name) or
                name.startswith("/") or any(p in ("", ".", "..") for p in name.split("/"))):
            raise Rejected("invalid bundle path")
        if sha256(root / name) != entry["sha256"]:
            raise Rejected("bundle file checksum mismatch")
        lines.append(entry["sha256"] + " " + name + "\n")
    actual = hashlib.sha256("".join(lines).encode("utf-8")).hexdigest()
    if actual != manifest["bundle"]["sha256"]:
        raise Rejected("bundle manifest checksum mismatch")
    return dict((entry["file"], entry["sha256"]) for entry in entries)


def validate_request(request):
    if request.get("schema_version") != 1:
        raise Rejected("unsupported request version")
    # jsonlite encodes empty R lists as []; normalize these empty mappings only.
    for key in ("params", "inputs"):
        if request.get(key) == []:
            request[key] = {}
        if not isinstance(request.get(key), dict):
            raise Rejected("invalid request mapping")
    for name, item in request["inputs"].items():
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
            raise Rejected("invalid input name")
        if sha256(item["path"]) != item["sha256"]:
            raise Rejected("input checksum mismatch")


def terminate_group(child):
    if child is None:
        return
    try:
        os.killpg(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        child.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    child.wait()


def captured_version(argv, env, timeout=10, limit=65536):
    child = None
    handlers = {}
    def cancelled(signum, frame):
        raise Rejected("engine version check interrupted")
    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            handlers[signum] = signal.signal(signum, cancelled)
        child = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        collected = bytearray()
        deadline = time.monotonic() + timeout
        with selectors.DefaultSelector() as selector:
            selector.register(child.stdout, selectors.EVENT_READ)
            while selector.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise Rejected("engine version check timed out")
                for key, _ in selector.select(min(remaining, 0.2)):
                    block = os.read(key.fileobj.fileno(), min(4096, limit + 1 - len(collected)))
                    if not block:
                        selector.unregister(key.fileobj)
                    else:
                        collected.extend(block)
                        if len(collected) > limit:
                            raise Rejected("engine version output limit exceeded")
            remaining = deadline - time.monotonic()
            if remaining <= 0 or child.wait(timeout=remaining):
                raise Rejected("engine version check failed")
        return bytes(collected).decode("utf-8", errors="replace").strip()
    finally:
        for signum in handlers:
            signal.signal(signum, signal.SIG_IGN)
        terminate_group(child)
        if child is not None and child.stdout is not None:
            child.stdout.close()
        for signum, handler in handlers.items():
            signal.signal(signum, handler)


def engine_version(manifest, env):
    kind = manifest["kind"]
    flag = "-version" if kind == "nextflow" else "--version"
    output = captured_version([manifest["executable"], flag], env)
    if kind == "nextflow":
        match = re.search(r"\bversion\s+([^\s]+)", output)
        actual = match.group(1) if match else None
    else:
        actual = output
    if actual != manifest["version"]:
        raise Rejected("engine version mismatch")


def workflow_argv(manifest, bundle, request_path, request, output, scratch, env):
    kind = manifest["kind"]
    executable = manifest["executable"]
    entrypoint = bundle / manifest["entrypoint"]
    cpus = int(manifest["resources"]["cpu_slots"])
    memory = int(manifest["resources"]["memory_mb"])
    if cpus < 1 or memory < 1:
        raise Rejected("invalid resource request")
    # Workflow values stay JSON data; no analyst string enters command text.
    parameters = scratch / "parameters.json"
    parameters.write_text(json.dumps({"dshpc": {
        "request_file": str(request_path), "output_dir": str(output),
        "params": request["params"], "inputs": request["inputs"]}}), encoding="utf-8")
    env["DSHPC_REQUEST_FILE"] = str(request_path)
    env["DSHPC_OUTPUT_DIR"] = str(output)
    env["XDG_CACHE_HOME"] = str(scratch / "cache")
    if kind == "nextflow":
        env.update(NXF_OFFLINE="true", NXF_DISABLE_CHECK_LATEST="true",
                   NXF_ANSI_LOG="false", NXF_VER=manifest["version"])
        # The pinned image supplies NXF_HOME and all runtime/plugin dependencies.
        config = scratch / "nextflow.config"
        config.write_text(
            "process.executor = 'local'\n"
            f"executor.cpus = {cpus}\nexecutor.memory = '{memory} MB'\n"
            f"executor.queueSize = {cpus}\n"
            "docker.enabled = false\npodman.enabled = false\n"
            "singularity.enabled = false\napptainer.enabled = false\n"
            "conda.enabled = false\nwave.enabled = false\nfusion.enabled = false\n",
            encoding="utf-8")
        configs = [str(bundle / "nextflow.config")] if (bundle / "nextflow.config").is_file() else []
        configs.append(str(config))
        argv = [executable, "-C", ",".join(configs), "-log", str(scratch / "nextflow.log"),
                "run", str(entrypoint), "-offline", "-work-dir", str(scratch / "work"),
                "-params-file", str(parameters)]
    elif kind == "snakemake":
        env.pop("SNAKEMAKE_PROFILE", None)
        argv = [executable, "--snakefile", str(entrypoint), "--cores", str(cpus),
                "--resources", f"mem_mb={memory}", "--executor", "local",
                "--scheduler", "greedy", "--profile", "none", "--workflow-profile", "none",
                "--directory", str(scratch), "--configfile", str(parameters)]
    else:
        raise Rejected("unknown workflow kind")
    engine_version(manifest, env)
    return argv


def map_argv(manifest, checksums, request_path, request, output, scratch, env,
             manifest_directory=Path("/etc/holoscan")):
    # The exported manifests and the manifests in the immutable image must match.
    for name in ("app.json", "pkg.json"):
        if sha256(manifest_directory / name) != checksums[name]:
            raise Rejected("MAP image manifest checksum mismatch")
    application = load_json(manifest_directory / "app.json")
    package = load_json(manifest_directory / "pkg.json")
    if not isinstance(package, dict) or application.get("type") != "application":
        raise Rejected("MAP must be a finite batch application")
    if application.get("version") != manifest["version"]:
        raise Rejected("MAP application version mismatch")
    app_timeout = application.get("timeout", 0)
    if not isinstance(app_timeout, (float, int)) or app_timeout < 0:
        raise Rejected("invalid MAP application timeout")
    if app_timeout:
        manifest["timeout_secs"] = min(manifest["timeout_secs"], app_timeout)
    command = application.get("command")
    if not isinstance(command, str):
        raise Rejected("MAP command must be a string")
    lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|<>()")
    lexer.whitespace_split = True
    tokens = list(lexer)
    if any(re.fullmatch(r"[;&|<>()]+", token) for token in tokens):
        raise Rejected("MAP shell operators are not allowed")
    args = manifest.get("map_args", [])
    if isinstance(args, str):
        args = [args]  # jsonlite auto_unbox for a single static argument
    argv = [manifest["executable"], *args]
    if shlex.split(command) != argv:
        raise Rejected("MAP command does not match approved argv")
    # Reject text interpreters again after reading the image's manifest.
    executable = Path(argv[0]).name.lower()
    if executable in {"sh", "bash", "dash", "zsh", "ksh", "csh", "tcsh", "fish",
                       "cmd", "powershell", "pwsh", "env", "xargs", "sudo", "su", "busybox"}:
        raise Rejected("MAP command wrappers are not allowed")
    if re.fullmatch(r"(python[0-9.]*|pypy[0-9.]*|r|rscript|perl|ruby|node|nodejs|php|lua|julia)", executable):
        if any(re.match(r"^(-[ceEr]|--eval|--execute|--command)", arg) for arg in argv[1:]):
            raise Rejected("MAP interpreter text is not allowed")
    declared_env = application.get("environment", {})
    if not isinstance(declared_env, dict):
        raise Rejected("invalid MAP environment")
    for name, value in declared_env.items():
        if (not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) or
                name.startswith("DSHPC_") or not isinstance(value, str) or "\0" in value):
            raise Rejected("invalid MAP environment entry")
        env[name] = value
    # Only declared data files enter the MAP input directory, under port names.
    inputs = scratch / "inputs"
    inputs.mkdir(mode=0o700)
    for name, item in request["inputs"].items():
        source = regular(item["path"])
        target = inputs / name
        shutil.copyfile(source, target)
        if sha256(target) != item["sha256"]:
            raise Rejected("MAP input copy checksum mismatch")
    env.update(HOLOSCAN_INPUT_PATH=str(inputs), HOLOSCAN_OUTPUT_PATH=str(output),
               HOLOSCAN_WORKDIR=str(scratch), HOLOSCAN_LOGS=str(scratch / "logs"),
               MONAI_INPUTPATH=str(inputs), MONAI_OUTPUTPATH=str(output),
               DSHPC_REQUEST_FILE=str(request_path), DSHPC_OUTPUT_DIR=str(output))
    return argv


def run_workflow(argv, env, scratch, timeout):
    """Supervise the complete engine process group and remove private scratch."""
    if not isinstance(timeout, (int, float)) or not 0 < timeout <= 604800:
        raise Rejected("invalid pipeline timeout")
    child = None
    handlers = {}
    def cancelled(signum, frame):
        raise Cancelled(signum)
    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            handlers[signum] = signal.signal(signum, cancelled)
        child = subprocess.Popen(argv, env=env, cwd=scratch, start_new_session=True)
        try:
            return child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return 124
        except Cancelled as error:
            return 128 + error.signum
    finally:
        # A workflow cannot leave background children behind even after success.
        for signum in handlers:
            signal.signal(signum, signal.SIG_IGN)
        terminate_group(child)
        for signum, handler in handlers.items():
            signal.signal(signum, handler)


def launch(manifest_path, request_path, output):
    os.umask(0o007)
    manifest_path = regular(manifest_path)
    request_path = regular(request_path)
    manifest = load_json(manifest_path)
    if manifest.get("schema_version") != 1:
        raise Rejected("unsupported pipeline adapter version")
    bundle = manifest_path.parent / "bundle"
    checksums = bundle_files(manifest, bundle)
    request = load_json(request_path)
    validate_request(request)
    output = Path(output).absolute()
    if not output.is_dir() or any(p.is_symlink() for p in (output, *output.parents)):
        raise Rejected("invalid output directory")
    # Keep engine scratch on the job volume; engines may create legitimate
    # internal links, which must be gone before dsHPC validates the output tree.
    scratch = Path(tempfile.mkdtemp(prefix=".dshpc-pipeline-", dir=output))
    env = dict(os.environ)
    try:
        if manifest["kind"] == "monai":
            argv = map_argv(manifest, checksums, request_path, request, output, scratch, env)
        else:
            argv = workflow_argv(manifest, bundle, request_path, request, output, scratch, env)
        return run_workflow(argv, env, scratch, manifest["timeout_secs"])
    finally:
        shutil.rmtree(scratch)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--request", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    try:
        return launch(args.manifest, args.request, args.output)
    except (Rejected, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        # Avoid paths, input values, app diagnostics and secrets in public errors.
        print("dsHPC pipeline preflight failed", file=sys.stderr)
        return 125
    return 0


if __name__ == "__main__":
    sys.exit(main())
