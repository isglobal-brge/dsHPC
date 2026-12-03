#!/usr/bin/env python3
"""dsHPC delegation protocol v1. Requires Python >=3.9 and cryptography >=41.

This module is a data-node broker / measured-supervisor building block, not a
TEE or a network sandbox. SIMULATED evidence proves no hardware confidentiality.
Private keys and plaintext requests must never enter scheduler argv or logs.
"""
import argparse
import base64
import contextlib
import datetime
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import socket
import sqlite3
import stat
import struct
import sys
import tempfile
import time
import urllib.request
import uuid

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, padding, rsa, utils
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

VERSION = "dshpc-delegation-v1"
SIMULATED = "SIMULATED / NO HARDWARE CONFIDENTIALITY"
CHUNK = 1024 * 1024
MAX_JSON = 1024 * 1024
GOOGLE_ISSUER = "https://confidentialcomputing.googleapis.com"
GOOGLE_JWKS = ("https://www.googleapis.com/service_accounts/v1/metadata/jwk/"
               "signer@confidentialspace-sign.iam.gserviceaccount.com")
TRUSTEE_PROFILE = "tag:github.com,2024:confidential-containers/Trustee"
TRUSTEE_TOKEN_FORMAT = "trustee-0.23.0-ear-04"
HEX = re.compile(r"^[0-9a-f]{64}$")
ID = re.compile(r"^[A-Za-z0-9_-]{1,128}$")


class Denied(ValueError):
    """Safe diagnostic codes only; never embed an untrusted value or token."""


def require(condition, code):
    if not condition:
        raise Denied(code)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("ascii")


def json_load(data):
    require(isinstance(data, (bytes, str)) and len(data) <= MAX_JSON, "json_size")
    def pairs(items):
        out = {}
        for key, value in items:
            require(key not in out, "json_duplicate_key")
            out[key] = value
        return out
    return json.loads(data, object_pairs_hook=pairs,
                      parse_constant=lambda _: (_ for _ in ()).throw(Denied("json_number")))


def read_json(path):
    with Path(path).open("rb") as stream:
        return json_load(stream.read(MAX_JSON + 1))


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def b64(value):
    return base64.b64encode(value).decode("ascii")


def un64(value):
    require(isinstance(value, str) and len(value) <= MAX_JSON, "base64_size")
    return base64.b64decode(value, validate=True)


def url64(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]*", value), "jwt_encoding")
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def public(key):
    return b64(key.public_key().public_bytes(serialization.Encoding.Raw,
                                            serialization.PublicFormat.Raw))


def private_key(path):
    path = Path(path)
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and
            not info.st_mode & 0o077, "private_key_permissions")
    require(info.st_size <= 16384, "private_key_size")
    key = serialization.load_pem_private_key(path.read_bytes(), password=None)
    require(isinstance(key, ed25519.Ed25519PrivateKey), "private_key_type")
    return key


def write_private_key(path, key):
    atomic_write(path, key.private_bytes(serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))


def atomic_write(path, data):
    path = Path(path)
    require(path.parent.is_dir() and not path.parent.is_symlink(), "destination_directory")
    fd, temp = tempfile.mkstemp(prefix=".dshpc-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


def sign(payload, signer):
    return {"payload": payload, "signature": b64(signer.sign(canonical(payload)))}


def verify_signed(envelope, signer_public):
    require(isinstance(envelope, dict) and set(envelope) == {"payload", "signature"},
            "signed_envelope")
    ed25519.Ed25519PublicKey.from_public_bytes(un64(signer_public)).verify(
        un64(envelope["signature"]), canonical(envelope["payload"]))
    return envelope["payload"]


def limits(policy):
    out = dict(max_files=128, max_input_bytes=256 * 1024 * 1024,
               max_output_bytes=256 * 1024 * 1024, lifetime_seconds=900,
               max_pending_jobs=100, max_evidence_age=120, max_state_records=10000,
               receipt_retention_seconds=86400)
    for key in out:
        if key in policy:
            value = policy[key]
            require(type(value) is int and 0 < value <= 2**40, "policy_limit")
            out[key] = value
    require(out["lifetime_seconds"] <= 86400 and out["max_evidence_age"] <= 600,
            "policy_lifetime")
    require(out["max_files"] <= 10000 and out["max_pending_jobs"] <= 10000
            and out["max_state_records"] <= 100000
            and out["receipt_retention_seconds"] <= 30*86400, "policy_queue_limit")
    return out


def validate_context(context, now=None):
    now = time.time() if now is None else now
    fields = {"protocol", "job_id", "step_index", "attempt_id", "attempt", "nonce",
              "runtime_digest", "input_digest", "parameter_digest", "contract_digest",
              "policy_digest", "created_at", "expires_at", "mode"}
    require(isinstance(context, dict) and set(context) == fields, "context_schema")
    require(context["protocol"] == VERSION, "protocol_version")
    for key in ("job_id", "attempt_id", "nonce"):
        require(isinstance(context[key], str) and ID.fullmatch(context[key]), "context_id")
    require(len(context["nonce"]) >= 32, "context_nonce")
    for key in ("runtime_digest", "input_digest", "parameter_digest", "contract_digest", "policy_digest"):
        require(isinstance(context[key], str) and HEX.fullmatch(context[key]), "context_digest")
    for key in ("attempt", "step_index", "created_at", "expires_at"):
        require(type(context[key]) is int and context[key] >= 0, "context_integer")
    require(context["attempt"] >= 1 and context["step_index"] >= 1, "context_attempt")
    require(context["mode"] in ("trusted", "confidential"), "context_mode")
    require(context["created_at"] <= now + 5 and now < context["expires_at"] and
            0 < context["expires_at"] - context["created_at"] <= 86400, "context_expired")
    return context


def new_context(job_id, step_index, attempt_id, attempt, runtime_digest,
                input_digest, parameter_digest, contract_digest, policy):
    now = int(time.time())
    context = dict(protocol=VERSION, job_id=job_id, step_index=step_index,
                   attempt_id=attempt_id, attempt=attempt, nonce=uuid.uuid4().hex + uuid.uuid4().hex,
                   runtime_digest=runtime_digest, input_digest=input_digest,
                   parameter_digest=parameter_digest, contract_digest=contract_digest,
                   policy_digest=digest(policy), created_at=now,
                   expires_at=now + limits(policy)["lifetime_seconds"], mode=policy["mode"])
    return validate_context(context)


def safe_relative(name):
    require(isinstance(name, str) and 0 < len(name) <= 1024 and "\\" not in name,
            "artifact_name")
    parts = PurePosixPath(name).parts
    require(not name.startswith("/") and all(p not in ("", ".", "..") for p in parts)
            and name == "/".join(parts), "artifact_path")
    require(all(re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", p) for p in parts), "artifact_name")
    return parts


@contextlib.contextmanager
def open_artifact(root, name):
    """Open each component without following links; reject aliased regular files."""
    parts = safe_relative(name)
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        file_fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
        with os.fdopen(file_fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "artifact_alias")
            yield stream, info
    finally:
        os.close(fd)


def hash_stream(stream, max_bytes=2**40):
    value = hashlib.sha256()
    size = 0
    for block in iter(lambda: stream.read(CHUNK), b""):
        size += len(block)
        require(size <= max_bytes, "artifact_size_limit")
        value.update(block)
    return value.hexdigest(), size


def file_record(root, name, max_bytes=2**40):
    with open_artifact(root, name) as (stream, info):
        require(info.st_size <= max_bytes, "artifact_size_limit")
        value, size = hash_stream(stream, max_bytes)
        require(size == info.st_size, "artifact_changed")
        return dict(name=name, sha256=value, size=size)


def tree_records(root, budget):
    root = Path(root)
    require(root.is_dir() and not root.is_symlink(), "artifact_directory")
    records, total = [], 0
    for current, dirs, files in os.walk(root, followlinks=False):
        dirs.sort()
        for name in dirs:
            require(not (Path(current) / name).is_symlink(), "artifact_symlink")
        for name in sorted(files):
            require(len(records) < budget["max_files"], "output_file_limit")
            relative = (Path(current) / name).relative_to(root).as_posix()
            record = file_record(root, relative, budget["max_output_bytes"] - total)
            total += record["size"]
            require(total <= budget["max_output_bytes"], "output_size_limit")
            records.append(record)
    return records


def file_key(key, salt, context):
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=salt,
                info=canonical([VERSION, "stream", context])).derive(key)


def encrypt_stream(stream, size, destination, key, context):
    """Versioned chunked AEAD: random per-file salt, ordered indexed chunks.

    This is dsHPC's envelope format, not a claim of compatibility with an
    existing streaming-AEAD standard. Every decrypt authenticates before publish.
    """
    salt = os.urandom(32)
    header = dict(version=VERSION, context=context, salt=b64(salt), size=size,
                  chunk=CHUNK, count=max(1, math.ceil(size / CHUNK)))
    encoded = canonical(header)
    cipher = AESGCM(file_key(key, salt, context))
    with Path(destination).open("xb") as out:
        os.chmod(destination, 0o600)
        out.write(struct.pack(">I", len(encoded)) + encoded)
        consumed = 0
        for index in range(header["count"]):
            block = stream.read(CHUNK)
            consumed += len(block)
            encrypted = cipher.encrypt(index.to_bytes(12, "big"), block,
                                       encoded + index.to_bytes(8, "big"))
            out.write(struct.pack(">I", len(encrypted)) + encrypted)
        require(consumed == size and not stream.read(1), "input_changed")
        out.flush()
        os.fsync(out.fileno())


def encrypt_file(source, destination, key, context):
    source = Path(source)
    with open_artifact(source.parent, source.name) as (stream, info):
        encrypt_stream(stream, info.st_size, destination, key, context)


def decrypt_file(source, destination, key, context, max_bytes):
    destination = Path(destination)
    require(not destination.exists(), "destination_exists")
    fd, temp = tempfile.mkstemp(prefix=".decrypt-", dir=destination.parent)
    try:
        source = Path(source)
        with open_artifact(source.parent, source.name) as (stream, _), os.fdopen(fd, "wb") as out:
            def exact(count):
                value = stream.read(count)
                require(len(value) == count, "ciphertext_truncated")
                return value
            length = struct.unpack(">I", exact(4))[0]
            require(0 < length <= 65536, "ciphertext_header_size")
            encoded = exact(length)
            header = json_load(encoded)
            require(set(header) == {"version", "context", "salt", "size", "chunk", "count"}
                    and header["version"] == VERSION and header["context"] == context
                    and header["chunk"] == CHUNK, "ciphertext_context")
            size = header["size"]
            require(type(size) is int and 0 <= size <= max_bytes and
                    type(header["count"]) is int and
                    header["count"] == max(1, math.ceil(size / CHUNK)), "ciphertext_size")
            salt = un64(header["salt"])
            require(len(salt) == 32, "ciphertext_salt")
            cipher = AESGCM(file_key(key, salt, context))
            total = 0
            for index in range(header["count"]):
                length = struct.unpack(">I", exact(4))[0]
                require(16 <= length <= CHUNK + 16, "ciphertext_chunk_size")
                block = cipher.decrypt(index.to_bytes(12, "big"), exact(length),
                                       encoded + index.to_bytes(8, "big"))
                require(len(block) == min(CHUNK, size - total), "ciphertext_chunk_length")
                out.write(block)
                total += len(block)
            require(total == size and not stream.read(1), "ciphertext_trailing_bytes")
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp, destination)
    finally:
        with contextlib.suppress(OSError):
            os.close(fd)
        Path(temp).unlink(missing_ok=True)


def artifact_context(context, name, direction):
    return dict(request=digest(context), name=name, direction=direction)


def key_binding(context, exchange_public, signing_public):
    return digest(dict(context=context, exchange_public=exchange_public,
                       signing_public=signing_public))


class Verifier:
    """Site-installed plugin. Never trust raw claims or a worker's trusted=true."""
    name = None
    hardware = False
    def verify(self, evidence, context, policy, now):
        raise Denied("verifier_unavailable")


class SimulatedVerifier(Verifier):
    name = "simulated"
    def verify(self, evidence, context, policy, now):
        require(policy.get("production", True) is False, "simulated_refused_in_production")
        claims = verify_signed(evidence["quote"], policy["simulated_authority_public_key"])
        require(claims.get("warning") == SIMULATED and claims.get("context") == context,
                "simulated_context")
        require(type(claims.get("issued_at")) is int and
                now - limits(policy)["max_evidence_age"] <= claims["issued_at"] <= now + 5,
                "evidence_stale")
        require(claims.get("binding") == key_binding(context, evidence["exchange_public"],
                                                     evidence["signing_public"]), "evidence_key_binding")
        require(claims.get("image_digest") == policy["image_digest"] and
                claims.get("debug") is False, "simulated_policy")
        return {"verifier": self.name, "hardware": False, "warning": SIMULATED}


class GoogleConfidentialSpaceVerifier(Verifier):
    name = "google-confidential-space-tdx"
    hardware = True
    def __init__(self, jwks_loader=None):
        # Dependency injection is for deterministic tests; production factory pins HTTPS endpoint.
        self.jwks_loader = jwks_loader or self._fetch_jwks

    @staticmethod
    def _fetch_jwks():
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args, **kwargs):
                raise Denied("jwks_redirect")
        opener = urllib.request.build_opener(NoRedirect())
        with opener.open(GOOGLE_JWKS, timeout=5) as response:
            require(response.status == 200 and response.geturl() == GOOGLE_JWKS, "jwks_endpoint")
            body = response.read(MAX_JSON + 1)
        return json_load(body)

    def verify(self, evidence, context, policy, now):
        token = evidence["token"]
        require(isinstance(token, str) and len(token) <= 65536, "jwt_size")
        parts = token.split(".")
        require(len(parts) == 3, "jwt_parts")
        header, claims = json_load(url64(parts[0])), json_load(url64(parts[1]))
        require(header.get("alg") == "RS256" and isinstance(header.get("kid"), str)
                and not (set(header) - {"alg", "kid", "typ"}) and
                header.get("typ", "JWT") == "JWT", "jwt_header")
        keys = self.jwks_loader()["keys"]
        require(isinstance(keys, list) and len(keys) <= 32, "jwks_size")
        matching = [key for key in keys if key.get("kid") == header["kid"]]
        require(len(matching) == 1, "jwt_key")
        key = matching[0]
        require(key.get("kty") == "RSA" and key.get("alg", "RS256") == "RS256"
                and key.get("use", "sig") == "sig", "jwk_type")
        exponent, modulus = int.from_bytes(url64(key["e"]), "big"), int.from_bytes(url64(key["n"]), "big")
        require(exponent == 65537 and 2048 <= modulus.bit_length() <= 8192, "jwk_strength")
        rsa.RSAPublicNumbers(exponent, modulus).public_key().verify(
            url64(parts[2]), (parts[0] + "." + parts[1]).encode("ascii"),
            padding.PKCS1v15(), hashes.SHA256())
        require(claims.get("iss") == GOOGLE_ISSUER and claims.get("aud") == policy["audience"],
                "jwt_issuer_audience")
        for field in ("iat", "nbf", "exp"):
            require(type(claims.get(field)) is int, "jwt_time_type")
        require(now - limits(policy)["max_evidence_age"] <= claims["iat"] <= now + 5 and
                claims["nbf"] <= now + 5 and now < claims["exp"] and
                0 < claims["exp"] - claims["iat"] <= 3600,
                "jwt_freshness")
        nonce = key_binding(context, evidence["exchange_public"], evidence["signing_public"])
        require(claims.get("eat_nonce") in (nonce, [nonce]), "jwt_nonce_binding")
        require(claims.get("hwmodel") == "GCP_INTEL_TDX" and
                claims.get("attester_tcb") == ["INTEL"] and
                claims.get("dbgstat") == "disabled-since-boot" and
                claims.get("secboot") is True and claims.get("swname") == "CONFIDENTIAL_SPACE",
                "jwt_hardware_production")
        submods = claims.get("submods", {})
        space, container = submods.get("confidential_space", {}), submods.get("container", {})
        require("STABLE" in space.get("support_attributes", []) and
                space.get("monitoring_enabled", {}).get("memory") is False,
                "jwt_image_support")
        require(container.get("image_digest") == policy["image_digest"] and
                container.get("cmd_override", []) == [] and
                container.get("env_override", {}) == {} and
                container.get("restart_policy", "Never") == "Never", "jwt_workload")
        require(container.get("args") == policy["approved_args"] and
                container.get("env") == policy["approved_env"], "jwt_workload_config")
        require(claims.get("swversion") == policy["approved_swversion"], "jwt_os_version")
        allowed_accounts = policy["approved_service_accounts"]
        accounts = claims.get("google_service_accounts")
        require(isinstance(accounts, list) and len(accounts) > 0 and
                set(accounts).issubset(set(allowed_accounts)), "jwt_identity")
        tdx = claims.get("tdx")
        require(isinstance(tdx, list) and len(tdx) > 0, "jwt_tcb_missing")
        for claim in tdx:
            require(claim.get("gcp_attester_tcb_status") == "UpToDate" and
                    type(claim.get("tcb_evaluation_data_number")) is int and
                    claim["tcb_evaluation_data_number"] >= policy["minimum_tcb_evaluation_data_number"]
                    and isinstance(claim.get("gcp_attester_tcb_date"), str)
                    and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", claim["gcp_attester_tcb_date"])
                    and claim["gcp_attester_tcb_date"] >= policy["minimum_tcb_date"], "jwt_tcb_policy")
        require(not policy.get("require_gpu", False), "gpu_attestation_not_implemented")
        return {"verifier": self.name, "hardware": True, "image_digest": policy["image_digest"],
                "subject_digest": digest(claims.get("sub"))}


class AmdSevSnpVerifier(Verifier):
    name = "amd-sev-snp"
    def verify(self, evidence, context, policy, now):
        # A report signature alone does not establish a measured workload chain.
        # Never substitute SEV/SEV-ES tokens for SNP collateral verification.
        raise Denied("amd_sev_snp_verifier_unavailable")


def trustee_runtime_data(context, exchange_public, signing_public, policy):
    """Structured AS report-data: only public context/key digests, no job values.

    The supervisor must obtain hardware evidence over SHA-384(canonical(data)),
    padded as required by its TEE. AS must verify this binding, not merely sign
    caller-supplied JSON. See docs/TRUSTEE.md for the pinned upstream protocol.
    """
    return {"dshpc": {"protocol": VERSION, "audience": policy["audience"],
        "binding": key_binding(context, exchange_public, signing_public)}}


def trustee_azure_evidence_v2(tee, evidence):
    """Strict schema gate for an Azure-only AS ingress; not quote verification.

    Apply this to the decoded evidence at the AS trust boundary as well as in
    the supervisor. The upstream untagged enum otherwise permits v0 fallback,
    and EAR-04 does not tell a relying party which evidence version was used.
    """
    require(tee in ("az-snp-vtpm", "az-tdx-vtpm") and isinstance(evidence, dict),
            "trustee_azure_evidence_schema")
    require(type(evidence.get("version")) is int and evidence["version"] == 2,
            "trustee_azure_evidence_version")
    fields = {"version", "tpm_quote", "hcl_report", "vcek" if tee == "az-snp-vtpm" else "td_quote"}
    require(fields.issubset(evidence) and not (set(evidence) - fields - {"cc_eventlog"}) and
            len(canonical(evidence)) <= MAX_JSON, "trustee_azure_evidence_schema")
    for field in fields - {"version", "tpm_quote"}:
        value = evidence[field]
        require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]+={0,2}", value),
                "trustee_azure_evidence_encoding")
    quote = evidence["tpm_quote"]
    require(isinstance(quote, dict) and set(quote) == {"signature", "message", "pcrs"} and
            all(isinstance(quote[field], str) and re.fullmatch(r"(?:[0-9a-f]{2})+", quote[field])
                for field in ("signature", "message")) and
            isinstance(quote["pcrs"], list) and 10 <= len(quote["pcrs"]) <= 24 and
            all(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) for value in quote["pcrs"]),
            "trustee_azure_evidence_quote")
    eventlog = evidence.get("cc_eventlog")
    require(eventlog is None or (isinstance(eventlog, str) and
            re.fullmatch(r"[A-Za-z0-9+/]+={0,2}", eventlog)), "trustee_azure_evidence_eventlog")
    return evidence


def trustee_attestation_request(context, exchange_public, signing_public, policy,
                                tee_evidence, init_data_toml):
    """Build Trustee 0.23.0 REST /attestation input for a site's TLS transport.

    tee_evidence is the actual attester-produced JSON, never a dsHPC claim set.
    No hardware collection, key release, policy upload or network call occurs.
    """
    check_policy(policy)
    require(policy.get("verifier") == "trustee", "trustee_policy_verifier")
    validate_context(context)
    require(context["policy_digest"] == digest(policy), "trustee_context_policy")
    require(isinstance(tee_evidence, dict) and tee_evidence, "trustee_evidence_schema")
    if policy["trustee_tee"] in ("az-snp-vtpm", "az-tdx-vtpm"):
        trustee_azure_evidence_v2(policy["trustee_tee"], tee_evidence)
    require(isinstance(init_data_toml, str) and 0 < len(init_data_toml) <= MAX_JSON,
            "trustee_init_data_schema")
    encoded = base64.urlsafe_b64encode(canonical(tee_evidence)).rstrip(b"=").decode("ascii")
    request = {"verification_requests": [{"tee": policy["trustee_tee"],
        "evidence": encoded, "runtime_data": {"structured": trustee_runtime_data(
            context, exchange_public, signing_public, policy)},
        "runtime_data_hash_algorithm": "sha384",
        "init_data": {"init_data_toml": init_data_toml}}],
        "policy_ids": [policy["trustee_policy_id"]]}
    require(len(canonical(request)) <= MAX_JSON, "trustee_request_size")
    return request


def _trustee_ec_key(jwk):
    require(isinstance(jwk, dict) and jwk.get("kty") == "EC" and
            jwk.get("crv") == "P-256" and jwk.get("alg", "ES256") == "ES256" and
            jwk.get("use", "sig") == "sig" and "d" not in jwk and
            jwk.get("key_ops", ["verify"]) == ["verify"], "trustee_jwk_type")
    x, y = url64(jwk.get("x")), url64(jwk.get("y"))
    require(len(x) == len(y) == 32, "trustee_jwk_strength")
    try:
        key = ec.EllipticCurvePublicNumbers(int.from_bytes(x, "big"),
            int.from_bytes(y, "big"), ec.SECP256R1()).public_key()
    except ValueError:
        raise Denied("trustee_jwk_point") from None
    return key


def _trustee_claim(claims, path):
    # Administrator-selected paths only; restricted JSON Pointer subset.
    for part in path.split("/")[1:]:
        require(isinstance(claims, dict) and part in claims, "trustee_claim_missing")
        claims = claims[part]
    return claims


def _trustee_date(value):
    if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", value):
        return False
    try:
        datetime.datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
        return True
    except ValueError:
        return False


def _check_trustee_policy(policy):
    require(policy.get("trustee_token_format") == TRUSTEE_TOKEN_FORMAT,
            "trustee_policy_format")
    for field in ("audience", "trustee_issuer", "trustee_build"):
        require(isinstance(policy.get(field), str) and 1 <= len(policy[field]) <= 512,
                "trustee_policy_identity")
    require(policy["audience"].isascii() and all(ord(ch) >= 32 for ch in policy["audience"]),
            "trustee_policy_audience")
    require(isinstance(policy.get("trustee_policy_id"), str) and
            ID.fullmatch(policy["trustee_policy_id"]), "trustee_policy_id")
    jwks = policy.get("trustee_signing_jwks")
    require(isinstance(jwks, dict) and set(jwks) == {"keys"} and
            isinstance(jwks["keys"], list) and 1 <= len(jwks["keys"]) <= 8,
            "trustee_policy_keys")
    identities = []
    for jwk in jwks["keys"]:
        key = _trustee_ec_key(jwk)
        identities.append(key.public_bytes(serialization.Encoding.DER,
            serialization.PublicFormat.SubjectPublicKeyInfo))
    require(len(set(identities)) == len(identities), "trustee_policy_duplicate_key")
    require(isinstance(policy.get("trustee_init_data_digest"), str) and
            re.fullmatch(r"(?:[0-9a-f]{64}|[0-9a-f]{96}|[0-9a-f]{128})",
                         policy["trustee_init_data_digest"]), "trustee_policy_init_data")
    images = policy.get("trustee_workload_images")
    require(isinstance(images, list) and 1 <= len(images) <= 32 and
            all(isinstance(item, str) and len(item) <= 512 and
                re.fullmatch(r"[A-Za-z0-9._:/-]+@sha256:[0-9a-f]{64}", item)
                for item in images) and len(set(images)) == len(images) and
            any(item.endswith("@" + policy["image_digest"]) for item in images),
            "trustee_policy_images")
    trust = policy.get("trustee_trust_claims")
    require(isinstance(trust, dict) and set(trust) == {"hardware", "executables", "configuration"}
            and all(isinstance(values, list) and values and
                    all(type(value) is int and 1 <= value <= 31 for value in values)
                    for values in trust.values()), "trustee_policy_trust_claims")
    tee = policy.get("trustee_tee")
    require(tee in ("tdx", "snp", "sgx", "az-snp-vtpm", "az-tdx-vtpm"), "trustee_policy_tee")
    init_width = {"tdx": 96, "snp": 64, "sgx": 128,
                  "az-snp-vtpm": 64, "az-tdx-vtpm": 64}[tee]
    require(len(policy["trustee_init_data_digest"]) == init_width, "trustee_policy_init_data_width")
    measured = policy.get("trustee_measurements")
    mandatory = {
        "tdx": {"/quote/body/mr_td", "/quote/body/mr_seam", "/quote/body/rtmr_1", "/quote/body/rtmr_2"},
        "snp": {"/measurement"},
        "sgx": {"/body/mr_enclave", "/body/mr_signer", "/body/isv_prod_id"},
        "az-snp-vtpm": {"/measurement", "/tpm/pcr11"},
        "az-tdx-vtpm": {"/quote/body/mr_td", "/quote/body/mr_seam", "/tpm/pcr11"}
    }[tee]
    require(isinstance(measured, dict) and mandatory.issubset(measured) and
            len(measured) <= 32 and all(isinstance(path, str) and
            re.fullmatch(r"(?:/[A-Za-z0-9_.-]+)+", path) and ".." not in path and
            _trustee_measurement_value(tee, path, value) for path, value in measured.items()),
            "trustee_policy_measurements")
    if tee in ("tdx", "sgx", "az-tdx-vtpm"):
        require(_trustee_date(policy.get("trustee_minimum_tcb_date")), "trustee_policy_tcb_date")
    else:
        tcb = policy.get("trustee_minimum_tcb")
        require(isinstance(tcb, dict) and set(tcb) == {"bootloader", "microcode", "snp", "tee"} and
                all(type(value) is int and 0 <= value <= 255 for value in tcb.values()),
                "trustee_policy_tcb_svn")
    if tee == "sgx":
        svn = policy.get("trustee_sgx_minimum_svn")
        require(isinstance(svn, dict) and set(svn) == {"isv_svn", "config_svn"} and
                all(type(value) is int and 0 <= value <= 65535 for value in svn.values()),
                "trustee_policy_sgx_svn")


def _trustee_measurement_value(tee, path, value):
    if not isinstance(value, str):
        return False
    if tee == "az-snp-vtpm" and path == "/measurement":
        # Upstream Azure SNP emits the 48-byte launch measurement as standard
        # base64, unlike the hex used by its ordinary SNP verifier.
        return re.fullmatch(r"[A-Za-z0-9+/]{64}", value) is not None
    if tee in ("az-snp-vtpm", "az-tdx-vtpm") and path.startswith("/tpm/"):
        return bool(re.fullmatch(r"/tpm/pcr(?:[01][0-9]|2[0-3])", path) and
                    re.fullmatch(r"[0-9a-f]{64}", value))
    if tee == "sgx":
        width = {"/body/mr_enclave": 64, "/body/mr_signer": 64,
                 "/body/isv_prod_id": 4}.get(path)
        return bool(re.fullmatch(r"[0-9a-f]{" + str(width) + "}", value) if width else
                    re.fullmatch(r"(?:[0-9a-f]{2}){1,64}", value))
    return re.fullmatch(r"[0-9a-f]{96}", value) is not None


def _trustee_intel_tcb(hardware, policy):
    require(hardware.get("tcb_status") == "UpToDate" and
            hardware.get("collateral_expiration_status") == "0", "trustee_tcb_status")
    tcb_date = hardware.get("tcb_date")
    require(_trustee_date(tcb_date) and
            tcb_date >= policy["trustee_minimum_tcb_date"], "trustee_tcb_date")
    # Newer DCAP supplies the current level after a TD-preserving update.
    if "tcb_status_current" in hardware or "tcb_date_current" in hardware:
        current = hardware.get("tcb_date_current")
        require(hardware.get("tcb_status_current") == "UpToDate" and
                _trustee_date(current) and current >= policy["trustee_minimum_tcb_date"],
                "trustee_current_tcb")


def _trustee_sgx_uint(hardware, name, width):
    value = _trustee_claim(hardware, "/body/" + name)
    require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{" + str(width * 2) + "}", value),
            "trustee_sgx_integer")
    return int.from_bytes(bytes.fromhex(value), "little")


class TrusteeVerifier(Verifier):
    """Verify Trustee AS EAR-04 results against locally pinned trust anchors.

    Trustee verifies vendor evidence/collateral; dsHPC checks its signed result
    and preserves its own one-shot authorization, minimisation and result gates.
    No embedded key, token-selected URL or unverified runtime image is trusted.
    """
    name = "trustee"
    hardware = True

    def verify(self, evidence, context, policy, now):
        _check_trustee_policy(policy)
        token = evidence.get("token")
        require(isinstance(token, str) and len(token) <= 65536, "trustee_jwt_size")
        parts = token.split(".")
        require(len(parts) == 3, "trustee_jwt_parts")
        header, claims = json_load(url64(parts[0])), json_load(url64(parts[1]))
        require(isinstance(header, dict) and isinstance(claims, dict) and
                header.get("alg") == "ES256" and header.get("typ", "JWT") == "JWT" and
                not (set(header) - {"alg", "typ", "jwk"}), "trustee_jwt_header")
        # Upstream embeds its signer JWK. It identifies a locally pinned key;
        # its optional x5c/x5u fields neither establish trust nor trigger fetches.
        key = _trustee_ec_key(header.get("jwk"))
        encoded_key = key.public_bytes(serialization.Encoding.DER,
            serialization.PublicFormat.SubjectPublicKeyInfo)
        allowed = [_trustee_ec_key(item).public_bytes(serialization.Encoding.DER,
            serialization.PublicFormat.SubjectPublicKeyInfo)
            for item in policy["trustee_signing_jwks"]["keys"]]
        require(encoded_key in allowed, "trustee_signer_untrusted")
        signature = url64(parts[2])
        require(len(signature) == 64, "trustee_jwt_signature")
        key.verify(utils.encode_dss_signature(int.from_bytes(signature[:32], "big"),
            int.from_bytes(signature[32:], "big")),
            (parts[0] + "." + parts[1]).encode("ascii"), ec.ECDSA(hashes.SHA256()))
        require(claims.get("iss") == policy["trustee_issuer"] and
                claims.get("eat_profile") == TRUSTEE_PROFILE and
                claims.get("ear_verifier_id") == {"developer": "https://confidentialcontainers.org",
                    "build": policy["trustee_build"]}, "trustee_issuer_profile")
        require(type(claims.get("iat")) is int and type(claims.get("exp")) is int and
                now - limits(policy)["max_evidence_age"] <= claims["iat"] <= now + 5 and
                now < claims["exp"] and 0 < claims["exp"] - claims["iat"] <= 3600,
                "trustee_jwt_freshness")
        require("nbf" not in claims or (type(claims["nbf"]) is int and claims["nbf"] <= now + 5),
                "trustee_jwt_not_before")
        submods = claims.get("submods")
        require(isinstance(submods, dict) and set(submods) == {"cpu0"} and
                isinstance(submods["cpu0"], dict), "trustee_cpu_only")
        cpu = submods["cpu0"]
        require(claims.get("ear_status") == "affirming" and cpu.get("ear_status") == "affirming" and
                cpu.get("ear_appraisal_policy_ids") == [policy["trustee_policy_id"]],
                "trustee_appraisal_policy")
        vector = cpu.get("ear_trustworthiness_vector")
        require(isinstance(vector, dict) and all(type(value) is int and -32 <= value <= 31
                for value in vector.values()), "trustee_trust_vector")
        require(all(type(vector.get(name)) is int and vector[name] in values
                for name, values in policy["trustee_trust_claims"].items()), "trustee_trust_claims")
        attester, verified = cpu.get("ear_attester_claims"), cpu.get("ear_verifier_claims")
        require(isinstance(attester, dict) and isinstance(verified, dict), "trustee_claims_schema")
        require(attester.get("tee") == policy["trustee_tee"], "trustee_tee")
        expected = trustee_runtime_data(context, evidence["exchange_public"], evidence["signing_public"], policy)
        require(verified.get("runtime_data") == expected, "trustee_runtime_binding")
        require(attester.get("init_data") == policy["trustee_init_data_digest"], "trustee_init_data")
        init = verified.get("init_data")
        require(isinstance(init, dict) and isinstance(init.get("agent_policy_claims"), dict),
                "trustee_workload_policy")
        containers = init["agent_policy_claims"].get("containers")
        require(isinstance(containers, list) and 1 <= len(containers) <= 32, "trustee_containers")
        images = [_trustee_claim(item, "/OCI/Annotations/io.kubernetes.cri.image-name")
                  for item in containers]
        require(all(isinstance(item, str) for item in images) and
                sorted(images) == sorted(policy["trustee_workload_images"]), "trustee_workload_images")
        hardware = attester.get("claims")
        require(isinstance(hardware, dict), "trustee_hardware_claims")
        for path, expected_value in policy["trustee_measurements"].items():
            require(_trustee_claim(hardware, path) == expected_value, "trustee_measurement")
        tee = policy["trustee_tee"]
        if tee in ("tdx", "az-tdx-vtpm"):
            require(_trustee_claim(hardware, "/td_attributes/debug") is False,
                    "trustee_debug_enabled")
            _trustee_intel_tcb(hardware, policy)
        elif tee == "sgx":
            _trustee_intel_tcb(hardware, policy)
            flags = _trustee_sgx_uint(hardware, "attributes.flags", 8)
            require(flags & 1 and not (flags & 2) and flags & 0x80,
                    "trustee_sgx_debug_or_unbound_config")
            for name, minimum in policy["trustee_sgx_minimum_svn"].items():
                require(_trustee_sgx_uint(hardware, name, 2) >= minimum, "trustee_sgx_svn")
            require(_trustee_claim(hardware, "/body/config_id") == policy["trustee_init_data_digest"],
                    "trustee_sgx_config")
            report_data = hashlib.sha384(canonical(expected)).hexdigest() + "00" * 16
            require(attester.get("report_data") == report_data and
                    _trustee_claim(hardware, "/body/report_data") == report_data,
                    "trustee_sgx_report_data")
        else:
            azure = tee == "az-snp-vtpm"
            require((hardware.get("policy_debug_allowed") == "false" and
                     hardware.get("policy_migrate_ma") == "false") if azure else
                    (hardware.get("policy_debug_allowed") is False and
                     hardware.get("policy_migrate_ma") is False), "trustee_debug_migration")
            for name, minimum in policy["trustee_minimum_tcb"].items():
                value = hardware.get("reported_tcb_" + name)
                if azure:
                    require(isinstance(value, str) and re.fullmatch(r"(?:0|[1-9][0-9]{0,2})", value),
                            "trustee_tcb_svn")
                    value = int(value)
                require(type(value) is int and minimum <= value <= 255, "trustee_tcb_svn")
        if tee in ("az-snp-vtpm", "az-tdx-vtpm"):
            tpm = hardware.get("tpm")
            # Upstream 0.23.0 checks InitData against vector position 8, while
            # emitting PCR names from the quote selection. Requiring 0..8
            # avoids sparse-selection ambiguity; PCR11 pins the guest image.
            require(isinstance(tpm, dict) and len(tpm) <= 24 and
                    {"pcr%02d" % index for index in range(9)}.union({"pcr11"}).issubset(tpm) and
                    all(re.fullmatch(r"pcr(?:[01][0-9]|2[0-3])", name) and
                        isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value)
                        for name, value in tpm.items()), "trustee_azure_pcr_selection")
            require(tpm["pcr08"] == policy["trustee_init_data_digest"], "trustee_azure_init_pcr")
            require(attester.get("report_data") == hashlib.sha384(canonical(expected)).hexdigest(),
                    "trustee_azure_report_data")
        require(not policy.get("require_gpu", False), "gpu_attestation_not_implemented")
        return {"verifier": self.name, "hardware": True, "tee": policy["trustee_tee"],
            "image_digest": policy["image_digest"], "token_format": TRUSTEE_TOKEN_FORMAT,
            "policy_id": policy["trustee_policy_id"], "signer_sha256": hashlib.sha256(encoded_key).hexdigest()}


VERIFIERS = {item.name: item for item in (SimulatedVerifier, GoogleConfidentialSpaceVerifier,
                                        TrusteeVerifier, AmdSevSnpVerifier)}


def register_verifier(name, factory):
    """Administrator-installed Python extension; not selectable by job payloads."""
    require(ID.fullmatch(name) and name not in VERIFIERS, "verifier_registration")
    require(callable(factory), "verifier_factory")
    VERIFIERS[name] = factory


def check_policy(policy):
    require(isinstance(policy, dict) and policy.get("mode") in ("trusted", "confidential"), "policy_mode")
    limits(policy)
    require(type(policy.get("production", True)) is bool, "policy_production")
    if policy["mode"] == "trusted":
        require(len(un64(policy["supervisor_public_key"])) == 32, "supervisor_key")
    else:
        require(policy.get("verifier") in VERIFIERS and
                re.fullmatch(r"sha256:[0-9a-f]{64}", policy.get("image_digest", "")), "policy_verifier")
        require(not (policy.get("production", True) and policy["verifier"] == "simulated"),
                "simulated_refused_in_production")
        require(not policy.get("require_gpu", False), "gpu_attestation_not_implemented")
        if policy["verifier"] == "trustee":
            _check_trustee_policy(policy)
        if policy["verifier"] == "google-confidential-space-tdx":
            require(isinstance(policy.get("audience"), str) and 1 <= len(policy["audience"]) <= 512,
                    "policy_audience")
            require(isinstance(policy.get("approved_args"), list) and len(policy["approved_args"]) > 0
                    and all(isinstance(arg, str) for arg in policy["approved_args"]), "policy_args")
            require(isinstance(policy.get("approved_env"), dict), "policy_environment")
            require(isinstance(policy.get("approved_swversion"), list) and len(policy["approved_swversion"]) == 1
                    and re.fullmatch(r"[0-9]{6}", policy["approved_swversion"][0]), "policy_os_version")
            require(isinstance(policy.get("approved_service_accounts"), list)
                    and len(policy["approved_service_accounts"]) > 0
                    and all(isinstance(account, str) for account in policy["approved_service_accounts"]), "policy_identity")
            require(type(policy.get("minimum_tcb_evaluation_data_number")) is int
                    and policy["minimum_tcb_evaluation_data_number"] > 0, "policy_tcb_number")
            require(isinstance(policy.get("minimum_tcb_date"), str) and
                    re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", policy["minimum_tcb_date"]), "policy_tcb_date")
    return policy


class Broker:
    """Data-node-only SQLite state. Wrapping key is outside transport/artifacts.

    A site serves release() through its authenticated TLS service. This module
    intentionally does not create an unauthenticated Internet-facing endpoint.
    A lost response consumes the challenge; retry means a new attempt and keys.
    """
    def __init__(self, directory, policy, verifier=None):
        self.policy = check_policy(policy)
        require(policy["mode"] == "confidential", "broker_mode")
        self.verifier = verifier or VERIFIERS[policy["verifier"]]()
        require(self.verifier.name == policy["verifier"], "verifier_policy")
        require(not policy.get("production", True) or self.verifier.hardware,
                "nonhardware_refused_in_production")
        self.directory = Path(directory)
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = self.directory.lstat()
        require(stat.S_ISDIR(info.st_mode) and not info.st_mode & 0o077, "broker_permissions")
        self.key_path = self.directory / "wrapping.key"
        if not self.key_path.exists():
            fd = os.open(self.key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as out:
                out.write(os.urandom(32))
                out.flush()
                os.fsync(out.fileno())
        info = self.key_path.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and
                not info.st_mode & 0o077 and info.st_size == 32, "wrapping_key_permissions")
        self.wrapping_key = self.key_path.read_bytes()
        db_path = self.directory / "broker.sqlite"
        require(not db_path.is_symlink(), "broker_database_path")
        self.db = sqlite3.connect(db_path, timeout=5)
        os.chmod(db_path, 0o600)
        self.db.execute("PRAGMA journal_mode=DELETE")
        self.db.execute("CREATE TABLE IF NOT EXISTS metadata (host TEXT NOT NULL)")
        host = self.db.execute("SELECT host FROM metadata").fetchone()
        require(host is None or host[0] == socket.gethostname(), "broker_single_host")
        if host is None:
            self.db.execute("INSERT INTO metadata VALUES (?)", (socket.gethostname(),))
        self.db.execute("""CREATE TABLE IF NOT EXISTS attempts (
          job TEXT NOT NULL, step INTEGER NOT NULL, attempt INTEGER NOT NULL,
          attempt_id TEXT NOT NULL UNIQUE, context TEXT NOT NULL, keys BLOB NOT NULL,
          status TEXT NOT NULL, signing_public TEXT, evidence TEXT, receipt_hash TEXT,
          PRIMARY KEY(job,step,attempt))""")
        self.db.commit()
        self.cleanup()

    def cleanup(self, now=None):
        """Retire expired envelopes and prune bounded tombstones after expiry.

        Expired contexts can never release or register, even once their tombstone
        has been pruned. SQLite may retain freed pages up to this bounded highwater.
        """
        now = int(time.time()) if now is None else now
        cutoff = now - limits(self.policy)["receipt_retention_seconds"]
        with self.db:
            rows = self.db.execute("SELECT attempt_id,context FROM attempts").fetchall()
            require(len(rows) <= limits(self.policy)["max_state_records"], "broker_state_limit")
            for attempt_id, encoded in rows:
                expiry = json_load(encoded)["expires_at"]
                if expiry < cutoff:
                    self.db.execute("DELETE FROM attempts WHERE attempt_id=?", (attempt_id,))
                elif expiry <= now:
                    self.db.execute("UPDATE attempts SET keys=? WHERE attempt_id=?", (b"", attempt_id))

    def close(self):
        self.db.close()

    def stage(self, context, private_request, sources, bundle_dir, controller_signer):
        self.cleanup()
        validate_context(context)
        require(context["policy_digest"] == digest(self.policy), "broker_policy_changed")
        require(isinstance(sources, dict) and len(sources) <= limits(self.policy)["max_files"], "input_count")
        bundle = Path(bundle_dir)
        bundle.mkdir(mode=0o700, parents=True, exist_ok=False)
        keys = os.urandom(64)
        private = dict(request=private_request, inputs={})
        total = 0
        try:
            for logical, source in sources.items():
                safe_relative(logical)
                opaque = uuid.uuid4().hex
                source = Path(source)
                with open_artifact(source.parent, source.name) as (stream, info):
                    total += info.st_size
                    require(total <= limits(self.policy)["max_input_bytes"], "input_size_limit")
                    record = file_record(source.parent, source.name)
                    private["inputs"][logical] = dict(object=opaque, sha256=record["sha256"], size=info.st_size)
                    encrypt_stream(stream, info.st_size, bundle / (opaque + ".enc"), keys[:32],
                                   artifact_context(context, opaque, "input"))
            private_bytes = canonical(private)
            require(len(private_bytes) <= MAX_JSON, "private_request_size")
            import io
            encrypt_stream(io.BytesIO(private_bytes), len(private_bytes), bundle / "request.enc", keys[:32],
                           artifact_context(context, "request", "input"))
            public_request = sign({"context": context, "objects": sorted(p.name for p in bundle.iterdir())}, controller_signer)
            atomic_write(bundle / "request.json", canonical(public_request))
            nonce = os.urandom(12)
            wrapped = nonce + AESGCM(self.wrapping_key).encrypt(nonce, keys, canonical(context))
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                pending = self.db.execute("SELECT context FROM attempts WHERE status != 'accepted'").fetchall()
                count = sum(json_load(row[0])["expires_at"] > time.time() for row in pending)
                require(count < limits(self.policy)["max_pending_jobs"], "broker_queue_limit")
                records = self.db.execute("SELECT count(*) FROM attempts").fetchone()[0]
                require(records < limits(self.policy)["max_state_records"], "broker_state_limit")
                previous = self.db.execute("SELECT max(attempt) FROM attempts WHERE job=? AND step=?",
                                           (context["job_id"], context["step_index"])).fetchone()[0]
                require(previous is None or context["attempt"] > previous, "attempt_not_monotonic")
                self.db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,'staged',NULL,NULL,NULL)",
                    (context["job_id"], context["step_index"], context["attempt"], context["attempt_id"],
                     canonical(context).decode(), wrapped))
            return public_request
        except BaseException:
            shutil.rmtree(bundle)
            raise

    def _record(self, attempt_id):
        row = self.db.execute("SELECT context,keys,status,signing_public FROM attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
        require(row is not None, "attempt_unknown")
        context = json_load(row[0])
        validate_context(context)
        require(context["policy_digest"] == digest(self.policy), "broker_policy_changed")
        latest = self.db.execute("SELECT max(attempt) FROM attempts WHERE job=? AND step=?",
                                (context["job_id"], context["step_index"])).fetchone()[0]
        require(context["attempt"] == latest, "attempt_superseded")
        return context, row

    def _keys(self, context, row):
        value = row[1]
        return AESGCM(self.wrapping_key).decrypt(value[:12], value[12:], canonical(context))

    def release(self, attempt_id, evidence):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            context, row = self._record(attempt_id)
            require(row[2] == "staged", "challenge_consumed")
            require(isinstance(evidence, dict) and len(canonical(evidence)) <= MAX_JSON, "evidence_size")
            key = serialization.load_der_public_key(un64(evidence["exchange_public"]))
            require(isinstance(key, rsa.RSAPublicKey) and key.key_size == 3072 and
                    key.public_numbers().e == 65537, "exchange_key_type")
            require(len(un64(evidence["signing_public"])) == 32, "signing_key_type")
            verified = self.verifier.verify(evidence, context, self.policy, int(time.time()))
            require(verified.get("verifier") == self.policy["verifier"] and
                    (not self.policy.get("production", True) or verified.get("hardware") is True),
                    "verified_claims")
            binding = key_binding(context, evidence["exchange_public"], evidence["signing_public"])
            wrapped = key.encrypt(self._keys(context, row), padding.OAEP(
                mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=binding.encode()))
            self.db.execute("UPDATE attempts SET status='released',signing_public=?,evidence=? WHERE attempt_id=?",
                (evidence["signing_public"], canonical(verified).decode(), attempt_id))
            return dict(version=VERSION, binding=binding, wrapped_keys=b64(wrapped), evidence=verified)

    def verify_result(self, attempt_id, receipt, output_dir, destination):
        context, row = self._record(attempt_id)
        require(row[2] == "released", "completion_state")
        return verify_result(receipt, context, row[3], output_dir, destination,
                             limits(self.policy), self._keys(context, row)[32:])

    def acknowledge(self, attempt_id, receipt_hash):
        require(isinstance(receipt_hash, str) and HEX.fullmatch(receipt_hash), "receipt_hash")
        with self.db:
            row = self.db.execute("SELECT status,receipt_hash FROM attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
            require(row is not None and row[0] in ("released", "accepted"), "completion_state")
            require(row[0] != "accepted" or row[1] == receipt_hash, "acknowledgment_mismatch")
            self.db.execute("UPDATE attempts SET status='accepted',receipt_hash=?,keys=? WHERE attempt_id=?",
                            (receipt_hash, b"", attempt_id))
        return {"acknowledged": True}

    def accept_result(self, attempt_id, receipt, output_dir, destination):
        """Standalone acceptance. dsHPC R uses its own registration transaction instead."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            result = self.verify_result(attempt_id, receipt, output_dir, destination)
            self.db.execute("UPDATE attempts SET status='accepted',receipt_hash=?,keys=? WHERE attempt_id=?",
                            (result["receipt_hash"], b"", attempt_id))
        return result


class SupervisorSession:
    """Instantiate inside the measured supervisor; never attest caller-owned keys."""
    def __init__(self, request, controller_public):
        self.request = verify_signed(request, controller_public)
        self.context = validate_context(self.request["context"])
        require(self.context["mode"] == "confidential", "supervisor_mode")
        self.exchange = rsa.generate_private_key(public_exponent=65537, key_size=3072)
        self.signer = ed25519.Ed25519PrivateKey.generate()
        self.exchange_public = b64(self.exchange.public_key().public_bytes(
            serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))
        self.signing_public = public(self.signer)
        self.binding = key_binding(self.context, self.exchange_public, self.signing_public)
        self.keys = None

    def evidence(self, token):
        return dict(exchange_public=self.exchange_public, signing_public=self.signing_public, token=token)

    def receive_keys(self, envelope):
        require(envelope.get("version") == VERSION and envelope.get("binding") == self.binding, "key_envelope_context")
        keys = self.exchange.decrypt(un64(envelope["wrapped_keys"]), padding.OAEP(
            mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=self.binding.encode()))
        require(len(keys) == 64, "key_envelope_length")
        self.keys = keys

    def decrypt_inputs(self, bundle_dir, protected_dir, max_input_bytes):
        require(self.keys is not None, "keys_unavailable")
        bundle, protected = Path(bundle_dir), Path(protected_dir)
        protected.mkdir(mode=0o700, parents=True, exist_ok=False)
        try:
            decrypt_file(bundle / "request.enc", protected / "request.json", self.keys[:32],
                         artifact_context(self.context, "request", "input"), MAX_JSON)
            private = read_json(protected / "request.json")
            require(digest(private["request"].get("parameters", {})) == self.context["parameter_digest"],
                    "private_parameter_digest")
            total = 0
            for logical, record in private["inputs"].items():
                safe_relative(logical)
                require(ID.fullmatch(record["object"]), "input_object")
                target = protected / record["object"]
                decrypt_file(bundle / (record["object"] + ".enc"), target, self.keys[:32],
                             artifact_context(self.context, record["object"], "input"), max_input_bytes - total)
                actual = file_record(protected, record["object"])
                require(actual["sha256"] == record["sha256"] and actual["size"] == record["size"], "input_integrity")
                total += actual["size"]
                record["path"] = str(target)
            records = [dict(name=logical, sha256=record["sha256"], size=record["size"])
                       for logical, record in sorted(private["inputs"].items())]
            require(digest(records) == self.context["input_digest"], "private_input_digest")
            return private
        except BaseException:
            shutil.rmtree(protected)
            raise

    def seal_result(self, plaintext_dir, output_dir, budget):
        require(self.keys is not None, "keys_unavailable")
        output = Path(output_dir)
        output.mkdir(mode=0o700, parents=True, exist_ok=False)
        records = tree_records(plaintext_dir, budget)
        for index, record in enumerate(records):
            opaque = "output_%04d.enc" % index
            encrypt_file(Path(plaintext_dir) / record["name"], output / opaque, self.keys[32:],
                         artifact_context(self.context, opaque, "output"))
            record["object"] = opaque
        # Names, schemas and plaintext hashes can themselves identify data. Seal
        # the detailed manifest; sign only its ciphertext and opaque blob hashes.
        import io
        manifest = canonical({"outputs": records})
        require(len(manifest) <= MAX_JSON, "output_manifest_size")
        encrypt_stream(io.BytesIO(manifest), len(manifest), output / "manifest.enc", self.keys[32:],
                       artifact_context(self.context, "manifest", "output"))
        ciphertexts = tree_records(output, dict(budget, max_files=budget["max_files"] + 1,
            max_output_bytes=budget["max_output_bytes"] + MAX_JSON + (len(records)+1)*65536))
        return sign(dict(context=self.context, status="success", outputs=ciphertexts,
                         sealed_manifest="manifest.enc"), self.signer)


def trusted_result(request, controller_public, signer, output_dir, budget):
    context = validate_context(verify_signed(request, controller_public)["context"])
    require(context["mode"] == "trusted", "trusted_result_mode")
    return sign(dict(context=context, status="success", outputs=tree_records(output_dir, budget)), signer)


def verify_result(receipt, expected_context, signer_public, output_dir, destination, budget, output_key=None):
    validate_context(expected_context)
    payload = verify_signed(receipt, signer_public)
    encrypted = expected_context["mode"] == "confidential"
    fields = {"context", "status", "outputs"} | ({"sealed_manifest"} if encrypted else set())
    require(set(payload) == fields and payload["context"] == expected_context
            and payload["status"] == "success", "completion_context")
    if encrypted:
        require(output_key is not None, "output_mode")
        return verify_confidential_result(receipt, payload, expected_context, output_dir,
                                          destination, budget, output_key)
    require(output_key is None, "output_mode")
    records = payload["outputs"]
    require(isinstance(records, list) and len(records) <= budget["max_files"], "output_count")
    names, total = set(), 0
    for record in records:
        require(isinstance(record, dict) and set(record) == {"name", "sha256", "size"}, "output_record")
        safe_relative(record["name"])
        require(record["name"] not in names and HEX.fullmatch(record["sha256"]) and
                type(record["size"]) is int and record["size"] >= 0, "output_record")
        names.add(record["name"])
        total += record["size"]
        require(total <= budget["max_output_bytes"], "output_size_limit")
    actual_files = {r["name"] for r in tree_records(output_dir, budget)}
    require(actual_files == names, "output_inventory")
    destination = Path(destination)
    require(not destination.exists(), "quarantine_exists")
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=".verify-", dir=destination.parent))
    try:
        for record in records:
            target = temporary / record["name"]
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with open_artifact(output_dir, record["name"]) as (source, _), target.open("xb") as out:
                remaining = record["size"]
                while remaining:
                    block = source.read(min(CHUNK, remaining))
                    require(len(block) > 0, "output_truncated")
                    out.write(block)
                    remaining -= len(block)
                require(not source.read(1), "output_grew")
            actual = file_record(temporary, record["name"], record["size"])
            require(actual["sha256"] == record["sha256"] and actual["size"] == record["size"], "output_integrity")
        os.rename(temporary, destination)
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)
    return dict(receipt_hash=digest(receipt), attempt_id=expected_context["attempt_id"],
                output_dir=str(destination), outputs=records)


def verify_confidential_result(receipt, payload, context, output_dir, destination, budget, key):
    records = payload["outputs"]
    require(payload["sealed_manifest"] == "manifest.enc" and isinstance(records, list)
            and len(records) <= budget["max_files"] + 1, "sealed_output_schema")
    names = set()
    cap = budget["max_output_bytes"] + MAX_JSON + (len(records)+1)*65536
    total = 0
    for record in records:
        require(isinstance(record, dict) and set(record) == {"name", "sha256", "size"}, "sealed_output_record")
        name = record["name"]
        require(isinstance(name, str) and re.fullmatch(r"(?:output_[0-9]{4}|manifest)\.enc", name)
                and name not in names and HEX.fullmatch(record["sha256"])
                and type(record["size"]) is int and record["size"] >= 0, "sealed_output_record")
        actual = file_record(output_dir, name, cap - total)
        require(actual == record, "ciphertext_integrity")
        total += actual["size"]
        names.add(name)
    actual = tree_records(output_dir, dict(max_files=budget["max_files"]+1, max_output_bytes=cap))
    require({record["name"] for record in actual} == names and "manifest.enc" in names, "output_inventory")
    destination = Path(destination)
    require(not destination.exists(), "quarantine_exists")
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=".verify-", dir=destination.parent))
    try:
        private_manifest = temporary / ".sealed-manifest.json"
        decrypt_file(Path(output_dir) / "manifest.enc", private_manifest, key,
                     artifact_context(context, "manifest", "output"), MAX_JSON)
        manifest = read_json(private_manifest)
        private_manifest.unlink()
        require(set(manifest) == {"outputs"} and isinstance(manifest["outputs"], list)
                and len(manifest["outputs"]) <= budget["max_files"], "private_output_manifest")
        plain_names, objects, total = set(), {"manifest.enc"}, 0
        for record in manifest["outputs"]:
            require(isinstance(record, dict) and set(record) == {"name", "sha256", "size", "object"}, "private_output_record")
            safe_relative(record["name"])
            require(record["name"] not in plain_names and record["object"] in names
                    and record["object"] not in objects and HEX.fullmatch(record["sha256"])
                    and type(record["size"]) is int and record["size"] >= 0, "private_output_record")
            total += record["size"]
            require(total <= budget["max_output_bytes"], "output_size_limit")
            target = temporary / record["name"]
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            decrypt_file(Path(output_dir) / record["object"], target, key,
                         artifact_context(context, record["object"], "output"), record["size"])
            actual = file_record(temporary, record["name"], record["size"])
            require(actual["sha256"] == record["sha256"] and actual["size"] == record["size"], "output_integrity")
            plain_names.add(record["name"])
            objects.add(record["object"])
        require(objects == names, "private_output_inventory")
        os.rename(temporary, destination)
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)
    return dict(receipt_hash=digest(receipt), attempt_id=context["attempt_id"],
                output_dir=str(destination), outputs=manifest["outputs"])


def command(request):
    operation = request["operation"]
    policy = check_policy(request["policy"])
    if operation == "prepare":
        metadata = dict(request["metadata"])
        sources = request.get("sources") or {}
        require(isinstance(sources, dict) and len(sources) <= limits(policy)["max_files"], "input_count")
        input_records = []
        total = 0
        for logical, source in sorted(sources.items()):
            record = file_record(Path(source).parent, Path(source).name, limits(policy)["max_input_bytes"] - total)
            record["name"] = logical
            total += record["size"]
            require(total <= limits(policy)["max_input_bytes"], "input_size_limit")
            input_records.append(record)
        metadata["input_digest"] = digest(input_records)
        metadata["parameter_digest"] = digest(request["private_request"].get("parameters", {}))
        context = new_context(policy=policy, **metadata)
        signer = private_key(policy["controller_private_key_file"])
        if policy["mode"] == "trusted":
            signed = sign({"context": context}, signer)
        else:
            broker = Broker(policy["broker_directory"], policy)
            try:
                signed = broker.stage(context, request["private_request"], sources,
                                      request["bundle_dir"], signer)
            finally:
                broker.close()
        atomic_write(request["request_file"], canonical(signed))
        return dict(context=context, controller_public_key=public(signer), request_file=request["request_file"])
    if operation == "verify":
        receipt = read_json(request["receipt_file"])
        if policy["mode"] == "trusted":
            return verify_result(receipt, request["context"], policy["supervisor_public_key"],
                                 request["output_dir"], request["destination"], limits(policy))
        broker = Broker(policy["broker_directory"], policy)
        try:
            return broker.verify_result(request["context"]["attempt_id"], receipt,
                                        request["output_dir"], request["destination"])
        finally:
            broker.close()
    if operation == "acknowledge":
        broker = Broker(policy["broker_directory"], policy)
        try:
            return broker.acknowledge(request["attempt_id"], request["receipt_hash"])
        finally:
            broker.close()
    if operation == "release":
        broker = Broker(policy["broker_directory"], policy)
        try:
            return broker.release(request["attempt_id"], request["evidence"])
        finally:
            broker.close()
    raise Denied("operation_unknown")


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    sub.add_parser("bridge", help="one bounded private JSON request on stdin; safe response on stdout")
    result = sub.add_parser("sign-result", help="trusted supervisor; key must be outside runner mounts")
    result.add_argument("--request", required=True)
    result.add_argument("--controller-public", required=True)
    result.add_argument("--signer-private", required=True)
    result.add_argument("--output", required=True)
    result.add_argument("--receipt", required=True)
    result.add_argument("--max-bytes", type=int, default=256 * 1024 * 1024)
    result.add_argument("--max-files", type=int, default=128)
    args = parser.parse_args()
    try:
        if args.operation == "bridge":
            request = json_load(sys.stdin.buffer.read(MAX_JSON + 1))
            response = command(request)
            sys.stdout.buffer.write(canonical(response) + b"\n")
        else:
            request = read_json(args.request)
            receipt = trusted_result(request, args.controller_public, private_key(args.signer_private),
                                     args.output, dict(max_files=args.max_files, max_output_bytes=args.max_bytes))
            atomic_write(args.receipt, canonical(receipt))
    except Exception as error:
        code = str(error) if isinstance(error, Denied) else "delegation_rejected"
        sys.stderr.write(code + "\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
