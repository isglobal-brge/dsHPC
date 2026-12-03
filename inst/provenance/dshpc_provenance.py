#!/usr/bin/env python3
"""Optional offline Workflow Run RO-Crate and DSSE/in-toto/SLSA export.

No keys, paths, input bytes, or raw job specifications belong in the snapshot.
Only this module needs cryptography; ordinary dsHPC execution does not import it.
"""
import base64
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
from datetime import datetime, timezone

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

MAX_BYTES = 16 * 1024 * 1024
PAYLOAD_TYPE = "application/vnd.in-toto+json"
STATEMENT = "https://in-toto.io/Statement/v1"
PREDICATE = "https://slsa.dev/provenance/v1"
BUILD_TYPE = "https://github.com/isglobal-brge/dsHPC/blob/dev/0.5.0/docs/PROVENANCE.md#build-type-v1"
CRATE = "https://w3id.org/ro/crate/1.3"
PROCESS = "https://w3id.org/ro/wfrun/process/0.6"
WORKFLOW = "https://w3id.org/ro/wfrun/workflow/0.6"
WF_PROFILE = "https://w3id.org/workflowhub/workflow-ro-crate/1.1"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def no_duplicates(pairs):
    result = {}
    for k, v in pairs:
        require(k not in result, "duplicate JSON key")
        result[k] = v
    return result


def parse(data):
    require(len(data) <= MAX_BYTES, "metadata size bound")
    return json.loads(data, object_pairs_hook=no_duplicates,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite JSON")))


def encoded(value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8") + b"\n"
    require(len(data) <= MAX_BYTES, "metadata size bound")
    return data


def path_safe(path):
    path = Path(path).absolute()
    require(".." not in path.parts, "path traversal")
    for parent in (path, *path.parents):
        require(not parent.is_symlink(), "symbolic link")
    return path


def open_directory(path):
    """Return a directory descriptor, rejecting links at every path component."""
    path = path_safe(path)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path.anchor, flags)
    try:
        for component in path.parts[1:]:
            next_fd = os.open(component, flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


@contextlib.contextmanager
def parent_directory(path):
    path = path_safe(path)
    require(path.name not in ("", ".", ".."), "file name required")
    fd = open_directory(path.parent)
    try:
        yield fd, path.name
    finally:
        os.close(fd)


def open_regular_file(path):
    # Pin every parent before opening the basename; final O_NOFOLLOW alone
    # would still follow an intermediate symlink introduced after a check.
    with parent_directory(path) as (parent_fd, name):
        return os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)


def read_file(path, bound=MAX_BYTES, private=False):
    fd = open_regular_file(path)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1, "private regular file required")
        require(before.st_size <= bound, "file size bound")
        if private:
            require(before.st_mode & 0o077 == 0, "private key permissions")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            data = stream.read(bound + 1)
        after = os.fstat(fd)
        require((before.st_size, before.st_mtime_ns, before.st_ctime_ns) ==
                (after.st_size, after.st_mtime_ns, after.st_ctime_ns), "file changed")
        require(len(data) <= bound, "file size bound")
        return data
    finally:
        os.close(fd)


def file_digest(path):
    fd = open_regular_file(path)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1, "regular artifact required")
        digest = hashlib.sha256()
        with os.fdopen(fd, "rb", closefd=False) as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        after = os.fstat(fd)
        require((before.st_size, before.st_mtime_ns, before.st_ctime_ns) ==
                (after.st_size, after.st_mtime_ns, after.st_ctime_ns), "artifact changed")
        return digest.hexdigest()
    finally:
        os.close(fd)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def digest(value):
    require(isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value), "invalid digest")
    return value


def ref(value):
    return {"@id": value}


def pae(payload):
    kind = PAYLOAD_TYPE.encode("utf-8")
    return b"DSSEv1 " + str(len(kind)).encode() + b" " + kind + b" " + str(len(payload)).encode() + b" " + payload


def timestamp(value):
    if value is None:
        return None
    require(isinstance(value, str), "timestamp required")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(parsed.tzinfo is not None, "timestamp requires timezone")
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def validate_snapshot(s):
    require(isinstance(s, dict) and s.get("schema_version") == 1, "snapshot schema")
    require(set(s) <= {"schema_version", "invocation_id", "state", "started", "finished",
        "publication", "workflow_sha256", "runtime_sha256", "runtime_revision", "inputs",
        "outputs", "runners", "parameters", "workflow", "package_version"}, "unknown snapshot field")
    require(s["state"] in ("FINISHED", "PUBLISHED", "FAILED", "CANCELLED"), "terminal job required")
    for key in ("workflow_sha256", "runtime_sha256"):
        digest(s[key])
    if s.get("runtime_revision"):
        digest(s["runtime_revision"])
    if s.get("publication"):
        digest(s["publication"])
    require(re.fullmatch(r"urn:sha256:[a-f0-9]{64}", s["invocation_id"]), "invocation identity")
    s["started"] = timestamp(s.get("started"))
    s["finished"] = timestamp(s.get("finished"))
    for field in ("inputs", "outputs", "runners", "workflow"):
        require(isinstance(s[field], list) and len(s[field]) <= 10000, "bounded snapshot array")
    for field in ("inputs", "outputs"):
        for item in s[field]:
            require(set(item) == {"sha256"}, "artifact digest only")
            digest(item["sha256"])
    for runner in s["runners"]:
        require(set(runner) <= {"name", "sha256", "image_sha256", "bundle_sha256", "kind", "version"}, "runner identity only")
        require(re.fullmatch(r"runner_[0-9]+", runner["name"]), "runner alias")
        require(runner.get("kind", "argv") in ("argv", "nextflow", "snakemake", "monai"), "runner kind")
        if runner.get("version") is not None:
            require(isinstance(runner["version"], str) and
                    re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:[.-][A-Za-z0-9]+)*", runner["version"]), "runner version")
        for name in set(runner) - {"name", "kind", "version"}:
            digest(runner[name])
    # R represents an empty named list as []; normalise only the empty case.
    if s["parameters"] == []:
        s["parameters"] = {}
    require(isinstance(s["parameters"], dict), "parameter mapping")
    for step, values in s["parameters"].items():
        require(re.fullmatch(r"step_[0-9]+", step) and isinstance(values, dict), "parameter step")
        for name, value in values.items():
            require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name) and ".." not in name,
                    "parameter name")
            require(not re.search(r"password|secret|token|credential|patient|subject|(^|_)key($|_)", name, re.I),
                    "sensitive parameter")
            require(type(value) in (str, bool, int, float) and len(str(value)) <= 4096, "parameter scalar")
    for step in s["workflow"]:
        require(set(step) == {"type", "plane", "state"}, "workflow summary fields")
        require(all(isinstance(v, str) and re.fullmatch(r"[A-Za-z_]+", v) for v in step.values()),
                "workflow summary values")
    return s


def make_documents(s, builder, key_id):
    workflow_id = "urn:sha256:" + s["workflow_sha256"]
    run_id = s["invocation_id"]
    resources, input_ids, output_ids, dependencies, subjects = [], [], [], [], []
    software, software_ids, software_files = [], [], []
    for role, ids in (("inputs", input_ids), ("outputs", output_ids)):
        for i, item in enumerate(s[role], 1):
            alias = f"{role[:-1]}_{i:03d}"
            ident = f"{run_id}:{alias}"
            ids.append(ref(ident))
            resources.append({"@id": ident, "@type": "File", "name": alias,
                              "sha256": item["sha256"]})
            descriptor = {"name": alias, "digest": {"sha256": item["sha256"]}}
            (dependencies if role == "inputs" else subjects).append(descriptor)
    for runner in s["runners"]:
        software_id = "#" + runner["name"]
        software_ids.append(ref(software_id))
        tool = {"@id": software_id, "@type": "SoftwareApplication",
                "name": runner.get("kind", "argv"), "subjectOf": []}
        if runner.get("version"):
            tool["softwareVersion"] = runner["version"]
        for key, suffix in (("sha256", "definition"), ("image_sha256", "image"), ("bundle_sha256", "bundle")):
            if runner.get(key):
                alias = runner["name"] + "_" + suffix
                ident = run_id + ":" + alias
                software_files.append(ref(ident))
                tool["subjectOf"].append(ref(ident))
                resources.append({"@id": ident, "@type": "File", "name": alias, "sha256": runner[key],
                                  "description": "Pinned runner " + suffix + " identity; content retained server-side."})
                dependencies.append({"name": alias,
                                     "digest": {"sha256": runner[key]}})
        software.append(tool)
    dependencies += [{"name": "workflow", "digest": {"sha256": s["workflow_sha256"]}},
                     {"name": "runtime_contract", "digest": {"sha256": s["runtime_sha256"]}}]
    if s.get("runtime_revision"):
        dependencies.append({"name": "runtime_revision", "digest": {"sha256": s["runtime_revision"]}})
    action = {"@id": run_id, "@type": "CreateAction", "name": "dsHPC job execution",
              "instrument": ref(workflow_id), "agent": ref(builder), "object": list(input_ids),
              "result": output_ids, "actionStatus": ref("http://schema.org/" +
                ("CompletedActionStatus" if s["state"] in ("FINISHED", "PUBLISHED") else "FailedActionStatus"))}
    if s.get("started"):
        action["startTime"] = s["started"]
    if s.get("finished"):
        action["endTime"] = s["finished"]
    params = []
    for step, values in s["parameters"].items():
        for name, value in values.items():
            ident = f"#{step}-{name}"
            params.append({"@id": ident, "@type": "PropertyValue", "name": f"{step}.{name}", "value": value})
            action["object"].append(ref(ident))
    graph = [
        {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": ref("./"), "conformsTo": ref(CRATE)},
        {"@id": "./", "@type": "Dataset", "name": "Private dsHPC workflow run provenance",
         "description": "Detached provenance: data and full workflow remain on the authorized data node; parameter values excluded unless approved.",
         "datePublished": datetime.now(timezone.utc).isoformat(), "license": ref("#restricted"),
         "conformsTo": [ref(PROCESS), ref(WORKFLOW), ref(WF_PROFILE)], "mainEntity": ref(workflow_id),
         "hasPart": [ref(workflow_id), ref("run.json"), *input_ids, *output_ids, *software_files], "mentions": ref(run_id)},
        {"@id": "#restricted", "@type": "CreativeWork", "name": "Restricted site provenance",
         "description": "No permission for public redistribution or patient-level disclosure is granted."},
        {"@id": workflow_id, "@type": ["File", "SoftwareSourceCode", "ComputationalWorkflow"],
         "name": "Private dsHPC workflow declaration", "sha256": s["workflow_sha256"],
         "programmingLanguage": ref("#dshpc-language"),
         "softwareRequirements": software_ids,
         "description": "Exact durable job specification identified by SHA-256; content retained server-side."},
        {"@id": "#dshpc-language", "@type": "ComputerLanguage", "name": "dsHPC job specification",
         "version": s["package_version"]},
        {"@id": builder, "@type": "Organization", "name": "Site provenance builder",
         "identifier": key_id},
        {"@id": "run.json", "@type": "File", "encodingFormat": "application/json", "sha256": sha(encoded(s))},
        *[{"@id": profile, "@type": "CreativeWork", "name": name} for profile, name in
          ((PROCESS, "Process Run Crate"), (WORKFLOW, "Workflow Run Crate"), (WF_PROFILE, "Workflow RO-Crate"))],
        action, *resources, *software, *params]
    crate = {"@context": [CRATE + "/context", "https://w3id.org/ro/terms/workflow-run/context",
                           {"sha256": "https://schema.org/sha256"}], "@graph": graph}
    metadata = {"invocationId": run_id}
    if s.get("started"):
        metadata["startedOn"] = s["started"]
    if s.get("finished"):
        metadata["finishedOn"] = s["finished"]
    # Signing the crate and run manifest binds the entire detached bundle and
    # gives failed/no-output runs a concrete metadata subject as well.
    subjects += [{"name": "ro-crate-metadata.json", "digest": {"sha256": sha(encoded(crate))}},
                 {"name": "run.json", "digest": {"sha256": sha(encoded(s))}}]
    statement = {"_type": STATEMENT, "subject": subjects, "predicateType": PREDICATE,
        "predicate": {"buildDefinition": {"buildType": BUILD_TYPE,
            "externalParameters": s["parameters"],
            "internalParameters": {"parameterDisclosure": "explicit-allowlist-only", "state": s["state"],
                                   "publication": s.get("publication"), "signerKeyId": key_id},
            "resolvedDependencies": dependencies},
            "runDetails": {"builder": {"id": builder, "version": {"dsHPC": s["package_version"]}},
                           "metadata": metadata}}}
    return crate, statement


def export_bundle(snapshot, destination, private_key_file, builder_id):
    s = validate_snapshot(snapshot)
    require(isinstance(builder_id, str) and re.fullmatch(r"(?:https://|urn:)\S{1,1000}", builder_id), "builder URI")
    key = serialization.load_pem_private_key(read_file(private_key_file, 16384, private=True), password=None)
    require(isinstance(key, Ed25519PrivateKey), "Ed25519 signing key required")
    key_id = "sha256:" + sha(key.public_key().public_bytes(serialization.Encoding.DER,
                                                         serialization.PublicFormat.SubjectPublicKeyInfo))
    crate, statement = make_documents(s, builder_id, key_id)
    payload = encoded(statement)
    envelope = {"payloadType": PAYLOAD_TYPE, "payload": base64.b64encode(payload).decode("ascii"),
                "signatures": [{"keyid": key_id, "sig": base64.b64encode(key.sign(pae(payload))).decode("ascii")}]}
    # Bound and encode everything before creating the destination. mkdirat is
    # exclusive; unlike rename(), it cannot overwrite an existing empty dir.
    documents = [(name, encoded(value)) for name, value in
        (("run.json", s), ("ro-crate-metadata.json", crate),
         ("provenance.json", statement), ("provenance.dsse.json", envelope))]
    with parent_directory(destination) as (parent_fd, destination_name):
        require(os.fstat(parent_fd).st_mode & 0o007 == 0, "private parent directory required")
        try:
            os.mkdir(destination_name, mode=0o700, dir_fd=parent_fd)
        except FileExistsError:
            raise ValueError("new export directory required") from None
        directory_fd = None
        created = []
        directory_info = None
        try:
            directory_fd = os.open(destination_name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                                   dir_fd=parent_fd)
            opened_info = os.fstat(directory_fd)
            require(opened_info.st_uid == os.geteuid() and opened_info.st_mode & 0o077 == 0,
                    "private export directory required")
            directory_info = opened_info
            for name, data in documents:
                fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             0o600, dir_fd=directory_fd)
                created.append(name)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
            os.fsync(directory_fd)
            current = os.stat(destination_name, dir_fd=parent_fd, follow_symlinks=False)
            require((current.st_dev, current.st_ino) == (directory_info.st_dev, directory_info.st_ino),
                    "export directory replaced")
            os.fsync(parent_fd)
        except BaseException:
            # Cleanup only entries in our pinned directory. Never recurse into
            # a pathname that another process might have replaced.
            if directory_fd is not None:
                for name in created:
                    try:
                        os.unlink(name, dir_fd=directory_fd)
                    except FileNotFoundError:
                        pass
            if directory_info is not None:
                try:
                    current = os.stat(destination_name, dir_fd=parent_fd, follow_symlinks=False)
                    if (current.st_dev, current.st_ino) == (directory_info.st_dev, directory_info.st_ino):
                        os.rmdir(destination_name, dir_fd=parent_fd)
                except FileNotFoundError:
                    pass
            raise
        finally:
            if directory_fd is not None:
                os.close(directory_fd)


def verify_bundle(directory, public_key_file, expected_builder, artifacts=None):
    directory = path_safe(directory)
    directory_fd = open_directory(directory)
    try:
        require(set(os.listdir(directory_fd)) ==
                {"run.json", "ro-crate-metadata.json", "provenance.json", "provenance.dsse.json"}, "unexpected bundle members")
    finally:
        os.close(directory_fd)
    key = serialization.load_pem_public_key(read_file(public_key_file, 16384))
    require(isinstance(key, Ed25519PublicKey), "trusted Ed25519 key required")
    envelope = parse(read_file(directory / "provenance.dsse.json"))
    require(set(envelope) == {"payloadType", "payload", "signatures"} and
            envelope["payloadType"] == PAYLOAD_TYPE, "DSSE type")
    payload = base64.b64decode(envelope["payload"], validate=True)
    require(len(envelope["signatures"]) == 1, "one signature required")
    signature = envelope["signatures"][0]
    key.verify(base64.b64decode(signature["sig"], validate=True), pae(payload))
    statement = parse(payload)
    require(payload == read_file(directory / "provenance.json"), "statement substitution")
    require(statement["_type"] == STATEMENT and statement["predicateType"] == PREDICATE, "statement type")
    require(statement["predicate"]["buildDefinition"]["buildType"] == BUILD_TYPE, "build type")
    builder = statement["predicate"]["runDetails"]["builder"]["id"]
    require(isinstance(expected_builder, str) and builder == expected_builder, "builder mismatch")
    subjects = {}
    for item in statement["subject"]:
        require(item["name"] not in subjects, "duplicate subject")
        subjects[item["name"]] = digest(item["digest"]["sha256"])
    for name in ("run.json", "ro-crate-metadata.json"):
        require(subjects.get(name) == sha(read_file(directory / name)), "metadata digest mismatch")
    snapshot = validate_snapshot(parse(read_file(directory / "run.json")))
    key_id = "sha256:" + sha(key.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))
    # DSSE keyid is only a hint. The authenticated identity is pinned by the
    # verification key and checked against the signed builder record below.
    require(statement["predicate"]["buildDefinition"]["internalParameters"]["signerKeyId"] == key_id,
            "signed signer identity mismatch")
    crate = parse(read_file(directory / "ro-crate-metadata.json"))
    expected_crate, expected_statement = make_documents(snapshot, builder, key_id)
    # Creation time is the sole export-time field, bound by the statement.
    expected_crate["@graph"][1]["datePublished"] = crate["@graph"][1]["datePublished"]
    timestamp(crate["@graph"][1]["datePublished"])
    require(crate == expected_crate, "crate structure or lineage mismatch")
    expected_statement["subject"][-2]["digest"]["sha256"] = sha(encoded(crate))
    require(statement == expected_statement, "statement lineage mismatch")
    artifacts = artifacts or {}
    require(isinstance(artifacts, dict), "artifact mapping")
    known_files = dict(subjects)
    for item in statement["predicate"]["buildDefinition"]["resolvedDependencies"]:
        if re.fullmatch(r"input_[0-9]+", item["name"]):
            known_files[item["name"]] = item["digest"]["sha256"]
    for name, path in artifacts.items():
        require(re.fullmatch(r"(?:input|output)_[0-9]+", name) and name in known_files, "unknown artifact alias")
        require(file_digest(path) == known_files[name], "artifact digest mismatch")
    return True


def main():
    try:
        request = parse(sys.stdin.buffer.read(MAX_BYTES + 1))
        action = request.pop("action")
        if action == "export":
            export_bundle(**request)
        elif action == "verify":
            verify_bundle(**request)
        else:
            raise ValueError("unsupported operation")
        print('{"ok":true}')
    except Exception:
        # Never echo private metadata, filesystem paths, or key parser errors.
        print("Provenance operation refused.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
