"""Bounded protocol tests; offline JWT fixtures do NOT demonstrate a real TEE."""
import base64
import copy
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "inst" / "delegation"))
import dshpc_delegation as d
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

IMAGE = "sha256:" + "a" * 64


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="dshpc-protocol-")
        self.root = Path(self.temp.name)
        self.site = ed25519.Ed25519PrivateKey.generate()
        self.worker = ed25519.Ed25519PrivateKey.generate()
        self.authority = ed25519.Ed25519PrivateKey.generate()
        self.policy = dict(mode="confidential", production=False, verifier="simulated",
            image_digest=IMAGE, simulated_authority_public_key=d.public(self.authority),
            max_input_bytes=1024**2, max_output_bytes=1024**2, max_pending_jobs=4)
        self.source = self.root / "patient-name-should-not-travel.json"
        self.source.write_text(json.dumps(list(range(101))))
        self.params = {"scale": 2}
        record = d.file_record(self.source.parent, self.source.name)
        record["name"] = "numbers.json"
        self.context = d.new_context("job_123", 1, uuid.uuid4().hex, 1, "b"*64,
            d.digest([record]), d.digest(self.params), "c"*64, self.policy)
        self.broker = d.Broker(self.root / "broker", self.policy)

    def tearDown(self):
        self.broker.close()
        self.temp.cleanup()

    def stage(self, context=None, bundle=None):
        return self.broker.stage(context or self.context, {"parameters": self.params},
            {"numbers.json": str(self.source)}, bundle or self.root / "bundle", self.site)

    def session(self):
        request = self.stage()
        session = d.SupervisorSession(request, d.public(self.site))
        evidence = self.evidence(session)
        envelope = self.broker.release(self.context["attempt_id"], evidence)
        session.receive_keys(envelope)
        return session, evidence

    def evidence(self, session):
        claims = dict(warning=d.SIMULATED, context=session.context,
            binding=session.binding, image_digest=IMAGE, debug=False, issued_at=int(time.time()))
        return dict(exchange_public=session.exchange_public, signing_public=session.signing_public,
                    quote=d.sign(claims, self.authority))

    def completion(self):
        session, evidence = self.session()
        out = self.root / "plain-output"
        out.mkdir()
        (out / "result.json").write_text('{"sum":10100}')
        receipt = session.seal_result(out, self.root / "sealed-output", d.limits(self.policy))
        return session, evidence, receipt

    def test_confidential_external_worker_end_to_end_and_replay(self):
        self.stage()
        worker_dir = self.root / "external-worker"
        worker_dir.mkdir()
        shutil.copytree(self.root / "bundle", worker_dir / "bundle")
        sent = b"".join(path.read_bytes() for path in (worker_dir / "bundle").iterdir())
        self.assertNotIn(self.source.name.encode(), sent)
        self.assertNotIn(b'"scale":2', sent)
        child = subprocess.Popen([sys.executable, str(Path(__file__).with_name("emulation_worker.py"))],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env={"PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"})
        try:
            start = dict(directory=str(worker_dir), mode="confidential", controller_public=d.public(self.site))
            child.stdin.write(d.canonical(start) + b"\n")
            child.stdin.flush()
            keys = d.json_load(child.stdout.readline())
            claims = dict(warning=d.SIMULATED, context=self.context, issued_at=int(time.time()),
                          debug=False, image_digest=IMAGE,
                          binding=d.key_binding(self.context, keys["exchange_public"], keys["signing_public"]))
            evidence = dict(keys, quote=d.sign(claims, self.authority))
            envelope = self.broker.release(self.context["attempt_id"], evidence)
            child.stdin.write(d.canonical(envelope) + b"\n")
            child.stdin.flush()
            out, err = child.communicate(timeout=20)
            self.assertEqual(child.returncode, 0, err)
            self.assertEqual(d.json_load(out), {"receipt_ready": True})
            self.assertEqual(err, b"")
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate()
        receipt = d.read_json(worker_dir / "receipt.json")
        self.assertNotIn(b"result.json", d.canonical(receipt))
        self.assertNotIn(b"result.json", b"".join(p.read_bytes() for p in (worker_dir / "output").iterdir()))
        result = self.broker.accept_result(self.context["attempt_id"], receipt, worker_dir / "output", self.root / "accepted")
        self.assertEqual(d.read_json(Path(result["output_dir"]) / "result.json"), {"sum": 10100})
        with self.assertRaises(d.Denied):
            self.broker.accept_result(self.context["attempt_id"], receipt, worker_dir / "output", self.root / "again")
        self.assertEqual(list(worker_dir.glob("SIMULATED-PLAINTEXT-*")), [])
        self.assertEqual(self.broker.db.execute("SELECT length(keys) FROM attempts WHERE attempt_id=?", (self.context["attempt_id"],)).fetchone()[0], 0)
        self.assertTrue(self.broker.acknowledge(self.context["attempt_id"], result["receipt_hash"])["acknowledged"])
        with self.assertRaises(d.Denied):
            self.broker.acknowledge(self.context["attempt_id"], "f" * 64)

    def test_trusted_external_worker_end_to_end(self):
        policy = dict(mode="trusted", supervisor_public_key=d.public(self.worker))
        context = dict(self.context, mode="trusted", policy_digest=d.digest(policy))
        worker_dir = self.root / "external-trusted"
        worker_dir.mkdir()
        (worker_dir / "input").mkdir()
        shutil.copyfile(self.source, worker_dir / "input" / "numbers.json")
        d.atomic_write(worker_dir / "private-request.json", d.canonical({"parameters": self.params}))
        request = d.sign({"context": context}, self.site)
        d.atomic_write(worker_dir / "request.json", d.canonical(request))
        key_file = self.root / "supervisor-key.pem"
        d.write_private_key(key_file, self.worker)
        run = subprocess.run([sys.executable, str(Path(__file__).with_name("emulation_worker.py"))],
            input=d.canonical(dict(directory=str(worker_dir), mode="trusted", controller_public=d.public(self.site),
                                   signer_private=str(key_file))) + b"\n", capture_output=True, timeout=20,
            env={"PATH": "/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1", "SECRET": "DO-NOT-INHERIT"})
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertNotIn(b"DO-NOT-INHERIT", run.stdout + run.stderr)
        receipt = d.read_json(worker_dir / "receipt.json")
        result = d.verify_result(receipt, context, d.public(self.worker), worker_dir / "output", self.root / "verified", d.limits(policy))
        self.assertEqual(d.read_json(Path(result["output_dir"]) / "result.json"), {"sum": 10100})
        (worker_dir / "output" / "result.json").write_text('{"sum":-999}')
        with self.assertRaises(d.Denied):
            d.verify_result(receipt, context, d.public(self.worker), worker_dir / "output", self.root / "tampered", d.limits(policy))
        self.assertFalse((self.root / "tampered").exists())

    def test_simulation_refused_production_and_unknown_verifier(self):
        for change in ({"production": True}, {"verifier": "unknown"}):
            with self.subTest(change=change), self.assertRaises(d.Denied):
                d.Broker(self.root / "denied", dict(self.policy, **change))
        with self.assertRaises(d.Denied):
            d.AmdSevSnpVerifier().verify({}, {}, {}, 0)
        with self.assertRaises(d.Denied):
            d.check_policy(dict(self.policy, require_gpu=True))

    def test_signed_context_tamper_matrix(self):
        session, _, receipt = self.completion()
        for field in ("job_id", "attempt_id", "runtime_digest", "input_digest", "parameter_digest", "nonce", "policy_digest"):
            changed = copy.deepcopy(receipt["payload"])
            changed["context"][field] = "X" + str(changed["context"][field])[1:]
            forged = d.sign(changed, session.signer)
            with self.subTest(field=field), self.assertRaises(d.Denied):
                self.broker.verify_result(self.context["attempt_id"], forged, self.root / "sealed-output", self.root / "bad")
        forged = copy.deepcopy(receipt)
        forged["signature"] = d.b64(os.urandom(64))
        with self.assertRaises(Exception):
            self.broker.verify_result(self.context["attempt_id"], forged, self.root / "sealed-output", self.root / "bad")

    def test_ciphertext_tamper_truncate_append_rejected_without_plaintext(self):
        session, _, receipt = self.completion()
        path = self.root / "sealed-output" / "output_0000.enc"
        raw = path.read_bytes()
        for data in (raw[:-1], raw + b"x", raw[:-1] + bytes([raw[-1] ^ 1])):
            path.write_bytes(data)
            with self.assertRaises(Exception):
                self.broker.verify_result(self.context["attempt_id"], receipt, path.parent, self.root / "bad")
            self.assertFalse((self.root / "bad").exists())
        path.write_bytes(raw)
        for data in (raw[:-1], raw + b"x", raw[:-1] + bytes([raw[-1] ^ 1])):
            path.write_bytes(data)
            with self.assertRaises(Exception):
                d.decrypt_file(path, self.root / "plaintext", session.keys[32:],
                    d.artifact_context(self.context, "output_0000.enc", "output"), 1024)
            self.assertFalse((self.root / "plaintext").exists())
            self.assertEqual(list(self.root.glob(".decrypt-*")), [])

    def test_key_substitution_expiry_and_challenge_replay(self):
        request = self.stage()
        session = d.SupervisorSession(request, d.public(self.site))
        evidence = self.evidence(session)
        changed = copy.deepcopy(evidence)
        changed["signing_public"] = d.public(self.worker)
        with self.assertRaises(d.Denied):
            self.broker.release(self.context["attempt_id"], changed)
        stale = copy.deepcopy(evidence["quote"]["payload"])
        stale["issued_at"] -= 1000
        with self.assertRaises(d.Denied):
            self.broker.release(self.context["attempt_id"], dict(evidence, quote=d.sign(stale, self.authority)))
        self.broker.release(self.context["attempt_id"], evidence)
        self.broker.close()
        self.broker = d.Broker(self.root / "broker", self.policy)
        with self.assertRaises(d.Denied):
            self.broker.release(self.context["attempt_id"], evidence)
        expired = dict(self.context, expires_at=int(time.time()) - 1)
        with self.assertRaises(d.Denied):
            d.validate_context(expired)

    def test_stale_attempt_and_non_monotonic_attempt(self):
        self.stage()
        with self.assertRaises(d.Denied):
            self.stage(dict(self.context, attempt_id=uuid.uuid4().hex), self.root / "duplicate")
        second = dict(self.context, attempt=2, attempt_id=uuid.uuid4().hex, nonce=uuid.uuid4().hex)
        self.stage(second, self.root / "second")
        with self.assertRaises(d.Denied):
            self.broker._record(self.context["attempt_id"])

    def test_path_links_extra_outputs_and_quota_rejected(self):
        output = self.root / "unsafe-output"
        output.mkdir()
        (output / "link").symlink_to(self.source)
        with self.assertRaises(Exception):
            d.tree_records(output, d.limits({}))
        (output / "link").unlink()
        os.link(self.source, output / "hardlink")
        with self.assertRaises(Exception):
            d.tree_records(output, d.limits({}))
        (output / "hardlink").unlink()
        for path in ("../escape", "/absolute", "a/../b", "a//b", "a\\b"):
            with self.subTest(path=path), self.assertRaises(d.Denied):
                d.safe_relative(path)
        (output / "large").write_bytes(b"abc")
        with self.assertRaises(d.Denied):
            d.tree_records(output, dict(max_files=1, max_output_bytes=1))
        _, _, receipt = self.completion()
        (self.root / "sealed-output" / "extra").write_bytes(b"x")
        with self.assertRaises(d.Denied):
            self.broker.verify_result(self.context["attempt_id"], receipt, self.root / "sealed-output", self.root / "bad")

    def test_parameter_and_input_digest_mismatch_prevents_execution(self):
        self.context["parameter_digest"] = "f" * 64
        session, _ = self.session()
        with self.assertRaises(d.Denied):
            session.decrypt_inputs(self.root / "bundle", self.root / "plaintext", 1024**2)
        self.assertFalse((self.root / "plaintext").exists())

    def test_broker_pending_quota_is_finite(self):
        self.policy["max_pending_jobs"] = 1
        self.context["policy_digest"] = d.digest(self.policy)
        self.stage()
        other = dict(self.context, job_id="job_other", attempt_id=uuid.uuid4().hex, nonce=uuid.uuid4().hex)
        with self.assertRaisesRegex(d.Denied, "broker_queue_limit"):
            self.stage(other, self.root / "over-quota")
        self.assertFalse((self.root / "over-quota").exists())

    def test_broker_expiry_retirement_and_retention_are_bounded(self):
        self.stage()
        expiry = self.context["expires_at"]
        self.broker.cleanup(expiry)
        self.assertEqual(self.broker.db.execute("SELECT length(keys) FROM attempts").fetchone()[0], 0)
        self.broker.cleanup(expiry + d.limits(self.policy)["receipt_retention_seconds"] + 1)
        self.assertEqual(self.broker.db.execute("SELECT count(*) FROM attempts").fetchone()[0], 0)
        with self.assertRaises(d.Denied):
            self.broker._record(self.context["attempt_id"])

    def test_private_key_permissions_and_json_duplicate_keys(self):
        path = self.root / "key.pem"
        d.write_private_key(path, self.site)
        os.chmod(path, 0o644)
        with self.assertRaises(d.Denied):
            d.private_key(path)
        with self.assertRaises(d.Denied):
            d.json_load('{"a":1,"a":2}')

    def test_google_signed_claims_positive_and_negative_matrix(self):
        rsa_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        def encoded(data):
            return base64.urlsafe_b64encode(data).rstrip(b"=").decode()
        pub = rsa_key.public_key().public_numbers()
        jwks = {"keys": [dict(kid="test", kty="RSA", alg="RS256", use="sig",
                             n=encoded(pub.n.to_bytes(256, "big")), e="AQAB")]}
        verifier = d.GoogleConfidentialSpaceVerifier(lambda: jwks)
        session = d.SupervisorSession(self.stage(), d.public(self.site))
        now = int(time.time())
        policy = dict(self.policy, production=True, verifier=verifier.name,
            audience="https://broker.example/attest", approved_args=["/approved-supervisor"],
            approved_env={}, approved_swversion=["261200"],
            approved_service_accounts=["worker@example.iam.gserviceaccount.com"],
            minimum_tcb_evaluation_data_number=18, minimum_tcb_date="2026-01-01T00:00:00Z")
        claims = dict(iss=d.GOOGLE_ISSUER, aud=policy["audience"], iat=now, nbf=now-1, exp=now+300,
            eat_nonce=[session.binding], hwmodel="GCP_INTEL_TDX", attester_tcb=["INTEL"],
            dbgstat="disabled-since-boot", secboot=True, swname="CONFIDENTIAL_SPACE", swversion=["261200"],
            google_service_accounts=policy["approved_service_accounts"],
            submods=dict(confidential_space=dict(support_attributes=["STABLE", "USABLE"], monitoring_enabled={"memory": False}),
                         container=dict(image_digest=IMAGE, args=["/approved-supervisor"], env={}, cmd_override=[], env_override={})),
            tdx=[dict(gcp_attester_tcb_status="UpToDate", gcp_attester_tcb_date="2026-11-01T00:00:00Z", tcb_evaluation_data_number=18)])
        def evidence(value, header=None):
            body = encoded(d.canonical(header or {"alg": "RS256", "kid": "test"})) + "." + encoded(d.canonical(value))
            sig = rsa_key.sign(body.encode(), padding.PKCS1v15(), hashes.SHA256())
            return session.evidence(body + "." + encoded(sig))
        self.assertTrue(verifier.verify(evidence(claims), self.context, policy, now)["hardware"])
        changes = {"iss": "wrong", "aud": "wrong", "iat": now-1000, "exp": now,
                   "eat_nonce": "wrong", "hwmodel": "GCP_AMD_SEV", "dbgstat": "enabled", "secboot": False,
                   "swname": "GCE", "swversion": ["old"], "attester_tcb": [], "tdx": [], "google_service_accounts": []}
        for field, value in changes.items():
            changed = copy.deepcopy(claims)
            changed[field] = value
            with self.subTest(field=field), self.assertRaises(d.Denied):
                verifier.verify(evidence(changed), self.context, policy, now)
        for key, value in (("image_digest", "sha256:"+"f"*64), ("cmd_override", ["sh"]),
                           ("env_override", {"SECRET": "bad"}), ("args", ["/bin/sh"]), ("env", {"X": "Y"})):
            changed = copy.deepcopy(claims)
            changed["submods"]["container"][key] = value
            with self.subTest(field=key), self.assertRaises(d.Denied):
                verifier.verify(evidence(changed), self.context, policy, now)
        for header in ({"alg": "none", "kid": "test"}, {"alg": "RS256", "kid": "test", "jku": "https://evil"}):
            with self.assertRaises(d.Denied):
                verifier.verify(evidence(claims, header), self.context, policy, now)
        forged = evidence(claims)
        forged["token"] = forged["token"][:-4] + "AAAA"
        with self.assertRaises(Exception):
            verifier.verify(forged, self.context, policy, now)


if __name__ == "__main__":
    unittest.main(verbosity=2)
