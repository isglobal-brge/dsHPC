#!/usr/bin/env python3
"""Synthetic signed Trustee EARs; no Trustee server or hardware was exercised."""
import base64
import copy
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "inst" / "delegation"))
import dshpc_delegation as d
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, utils


def encoded(value):
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def public_jwk(key):
    numbers = key.public_key().public_numbers()
    return dict(kty="EC", crv="P-256", alg="ES256",
        x=encoded(numbers.x.to_bytes(32, "big")), y=encoded(numbers.y.to_bytes(32, "big")))


class TrusteeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.authority = ec.generate_private_key(ec.SECP256R1())
        cls.fixture = d.read_json(Path(__file__).with_name("fixtures") / "trustee-ear-04.json")

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="dshpc-trustee-")
        self.root = Path(self.temp.name)
        self.controller = ed25519.Ed25519PrivateKey.generate()
        self.claims = copy.deepcopy(self.fixture)
        self.now = int(time.time())
        self.claims.update(iat=self.now, exp=self.now + 300)
        body = self.claims["submods"]["cpu0"]["ear_attester_claims"]["claims"]["quote"]["body"]
        self.policy = dict(mode="confidential", production=True, verifier="trustee",
            image_digest="sha256:" + "a" * 64, audience="https://broker.example.test/release",
            trustee_token_format=d.TRUSTEE_TOKEN_FORMAT,
            trustee_issuer=self.claims["iss"], trustee_build="attestation-service 0.23.0",
            trustee_policy_id="dshpc_test_v1", trustee_signing_jwks={"keys": [public_jwk(self.authority)]},
            trustee_tee="tdx", trustee_init_data_digest="c" * 96,
            trustee_workload_images=["registry.example.test/dshpc/supervisor@sha256:" + "a" * 64],
            trustee_measurements={"/quote/body/" + name: value for name, value in body.items()},
            trustee_trust_claims={"hardware": [2], "executables": [3], "configuration": [2]},
            trustee_minimum_tcb_date="2026-01-01T00:00:00Z")
        self.context = d.new_context("trustee_job", 1, uuid.uuid4().hex, 1,
            "b" * 64, d.digest([]), d.digest({}), "f" * 64, self.policy)
        self.request = d.sign({"context": self.context}, self.controller)
        self.session = d.SupervisorSession(self.request, d.public(self.controller))
        self.cpu = self.claims["submods"]["cpu0"]
        self.cpu["ear_verifier_claims"]["runtime_data"] = d.trustee_runtime_data(
            self.context, self.session.exchange_public, self.session.signing_public, self.policy)
        self.verifier = d.TrusteeVerifier()

    def tearDown(self):
        self.temp.cleanup()

    def evidence(self, claims=None, header=None, authority=None):
        authority = authority or self.authority
        header = header if header is not None else {"alg": "ES256", "typ": "JWT", "jwk": public_jwk(authority)}
        body = encoded(d.canonical(header)) + "." + encoded(d.canonical(claims if claims is not None else self.claims))
        signature = authority.sign(body.encode("ascii"), ec.ECDSA(hashes.SHA256()))
        r, s = utils.decode_dss_signature(signature)
        return self.session.evidence(body + "." + encoded(r.to_bytes(32, "big") + s.to_bytes(32, "big")))

    def verify(self, evidence=None, policy=None, context=None):
        return self.verifier.verify(evidence or self.evidence(), context or self.context,
            policy or self.policy, self.now)

    def configure_additional_platform(self, tee):
        """Synthetic EAR claims, using each pinned upstream verifier's types."""
        attester = self.cpu["ear_attester_claims"]
        if tee == "sgx":
            measured = {"/body/mr_enclave": "d" * 64, "/body/mr_signer": "e" * 64,
                        "/body/isv_prod_id": "0100"}
            self.policy.update(trustee_tee=tee, trustee_init_data_digest="c" * 128,
                trustee_measurements=measured, trustee_sgx_minimum_svn={"isv_svn": 3, "config_svn": 2})
            hardware = {"body": {"mr_enclave": "d" * 64, "mr_signer": "e" * 64,
                "isv_prod_id": "0100", "isv_svn": "0300", "config_svn": "0200",
                "attributes.flags": "8500000000000000", "config_id": "c" * 128},
                "tcb_status": "UpToDate", "collateral_expiration_status": "0",
                "tcb_date": "2026-11-01T00:00:00Z"}
        else:
            # SHA256 zero-seed PCR extension of a synthetic SHA256 InitData hash.
            init_pcr = hashlib.sha256(bytes(32) + bytes.fromhex("c" * 64)).hexdigest()
            self.policy.update(trustee_tee=tee, trustee_init_data_digest=init_pcr)
            if tee == "az-snp-vtpm":
                launch = base64.b64encode(bytes.fromhex("d" * 96)).decode("ascii")
                self.policy.update(trustee_measurements={"/measurement": launch, "/tpm/pcr11": "b" * 64},
                    trustee_minimum_tcb={"bootloader": 3, "microcode": 8, "snp": 4, "tee": 0})
                hardware = {"measurement": launch, "policy_debug_allowed": "false", "policy_migrate_ma": "false",
                    "reported_tcb_bootloader": "3", "reported_tcb_microcode": "8",
                    "reported_tcb_snp": "4", "reported_tcb_tee": "0"}
            else:
                hardware = copy.deepcopy(self.fixture["submods"]["cpu0"]["ear_attester_claims"]["claims"])
                body = hardware["quote"]["body"]
                self.policy["trustee_measurements"] = {"/quote/body/mr_td": body["mr_td"],
                    "/quote/body/mr_seam": body["mr_seam"], "/tpm/pcr11": "b" * 64}
            hardware["tpm"] = {"pcr%02d" % index: "0" * 64 for index in range(12)}
            hardware["tpm"].update(pcr08=init_pcr, pcr11="b" * 64)
        attester.update(tee=tee, init_data=self.policy["trustee_init_data_digest"], claims=hardware)
        self.context["policy_digest"] = d.digest(self.policy)
        runtime = d.trustee_runtime_data(self.context, self.session.exchange_public,
            self.session.signing_public, self.policy)
        self.cpu["ear_verifier_claims"]["runtime_data"] = runtime
        report_data = hashlib.sha384(d.canonical(runtime)).hexdigest()
        if tee == "sgx":
            report_data += "00" * 16
            hardware["body"]["report_data"] = report_data
        attester["report_data"] = report_data
        return hardware

    def reject_claim_mutations(self, changes):
        for path, value in changes:
            claims = copy.deepcopy(self.claims)
            target = claims["submods"]["cpu0"]["ear_attester_claims"]["claims"]
            parts = path.split("/")[1:]
            for part in parts[:-1]: target = target[part]
            target[parts[-1]] = value
            with self.subTest(path=path, value=value), self.assertRaises(d.Denied):
                self.verify(self.evidence(claims))

    def test_pinned_ear_signature_and_minimal_verified_receipt(self):
        d.check_policy(self.policy)
        verified = self.verify()
        self.assertTrue(verified["hardware"])
        self.assertEqual(verified["verifier"], "trustee")
        self.assertEqual(verified["tee"], "tdx")
        self.assertEqual(verified["image_digest"], self.policy["image_digest"])
        self.assertNotIn("runtime_data", verified)
        self.assertNotIn("token", verified)
        self.assertNotIn(self.context["nonce"], json.dumps(verified))

    def test_rest_protocol_builder_binds_expected_fields_without_private_parameters(self):
        raw = {"quote": "SYNTHETIC_NOT_HARDWARE"}
        request = d.trustee_attestation_request(self.context, self.session.exchange_public,
            self.session.signing_public, self.policy, raw, 'version = "0.1.0"')
        self.assertEqual(request["policy_ids"], ["dshpc_test_v1"])
        entry = request["verification_requests"][0]
        self.assertEqual(entry["tee"], "tdx")
        self.assertEqual(d.json_load(d.url64(entry["evidence"])), raw)
        self.assertEqual(entry["runtime_data_hash_algorithm"], "sha384")
        self.assertEqual(entry["init_data"], {"init_data_toml": 'version = "0.1.0"'})
        self.assertEqual(entry["runtime_data"]["structured"], self.cpu["ear_verifier_claims"]["runtime_data"])
        self.assertEqual(len(hashlib.sha384(d.canonical(entry["runtime_data"]["structured"])).digest()), 48)
        self.assertNotIn("parameters", request)
        with self.assertRaises(d.Denied):
            d.trustee_attestation_request(dict(self.context, policy_digest="0" * 64),
                self.session.exchange_public, self.session.signing_public, self.policy, raw, "init")

    def test_authority_signature_and_embedded_key_are_not_self_authenticating(self):
        rogue = ec.generate_private_key(ec.SECP256R1())
        with self.assertRaisesRegex(d.Denied, "signer_untrusted"):
            self.verify(self.evidence(authority=rogue))
        with self.assertRaises(InvalidSignature):
            self.verify(self.evidence(header={"alg": "ES256", "jwk": public_jwk(self.authority)}, authority=rogue))
        evidence = self.evidence()
        parts = evidence["token"].split(".")
        parts[2] = encoded(bytes(64))
        evidence["token"] = ".".join(parts)
        with self.assertRaises(InvalidSignature):
            self.verify(evidence)

    def test_header_algorithms_key_urls_and_critical_extensions_fail_closed(self):
        for change in ({"alg": "none"}, {"alg": "HS256"}, {"alg": "RS256"},
                       {"jku": "https://evil.test"}, {"x5u": "https://evil.test"},
                       {"crit": ["custom"]}, {"kid": "untrusted"}, {"typ": "unexpected"},
                       {"jwk": dict(public_jwk(self.authority), crv="P-384")}):
            header = dict(alg="ES256", typ="JWT", jwk=public_jwk(self.authority))
            header.update(change)
            with self.subTest(change=change), self.assertRaises(d.Denied):
                self.verify(self.evidence(header=header))
        # Certificate hints inside the embedded JWK do not select a trust anchor.
        self.assertTrue(self.verify(self.evidence(header={"alg": "ES256", "jwk":
            dict(public_jwk(self.authority), x5u="https://unused.invalid/cert", x5c=["unused"])}))["hardware"])

    def test_issuer_format_build_expiry_and_integer_time_checks(self):
        for field, value in {"iss": "wrong", "eat_profile": "old-format", "iat": self.now-601,
                "exp": self.now, "nbf": self.now+10, "ear_status": "warning",
                "ear_verifier_id": {"developer": "untrusted", "build": "attestation-service 0.23.0"}}.items():
            with self.subTest(field=field), self.assertRaises(d.Denied):
                self.verify(self.evidence(dict(self.claims, **{field: value})))
        for change in ({"iat": True}, {"iat": self.now+10}, {"exp": self.now+3601}, {"nbf": False}):
            with self.subTest(change=change), self.assertRaises(d.Denied):
                self.verify(self.evidence(dict(self.claims, **change)))

    def test_binding_rejects_key_context_and_audience_substitution(self):
        forged = dict(self.evidence(), signing_public=d.public(ed25519.Ed25519PrivateKey.generate()))
        with self.assertRaisesRegex(d.Denied, "runtime_binding"):
            self.verify(forged)
        for field in ("nonce", "job_id", "attempt_id", "input_digest", "parameter_digest", "runtime_digest"):
            changed = dict(self.context, **{field: "f" * 64})
            with self.subTest(field=field), self.assertRaisesRegex(d.Denied, "runtime_binding"):
                self.verify(context=changed)
        with self.assertRaisesRegex(d.Denied, "runtime_binding"):
            self.verify(policy=dict(self.policy, audience="https://other.example.test"))
        self.cpu["ear_verifier_claims"]["runtime_data"] = {"binding": self.session.binding}
        with self.assertRaisesRegex(d.Denied, "runtime_binding"):
            self.verify()

    def test_raw_or_self_asserted_runtime_image_is_never_workload_identity(self):
        self.cpu["ear_verifier_claims"]["runtime_data"]["image_digest"] = self.policy["image_digest"]
        self.cpu["ear_verifier_claims"].pop("init_data")
        with self.assertRaises(d.Denied):
            self.verify()

    def test_workload_digest_init_data_and_extra_container_are_pinned(self):
        for kind in ("init-digest", "image", "extra-container", "missing-init", "unverified-init"):
            claims = copy.deepcopy(self.claims)
            cpu = claims["submods"]["cpu0"]
            containers = cpu["ear_verifier_claims"]["init_data"]["agent_policy_claims"]["containers"]
            if kind == "init-digest": cpu["ear_attester_claims"]["init_data"] = "0" * 96
            if kind == "image": containers[0]["OCI"]["Annotations"]["io.kubernetes.cri.image-name"] = "supervisor:latest"
            if kind == "extra-container": containers.append(copy.deepcopy(containers[0]))
            if kind == "missing-init": cpu["ear_verifier_claims"].pop("init_data")
            if kind == "unverified-init": cpu["ear_attester_claims"]["init_data_claims"] = cpu["ear_verifier_claims"].pop("init_data")
            with self.subTest(kind=kind), self.assertRaises(d.Denied):
                self.verify(self.evidence(claims))

    def test_tdx_debug_tcb_collateral_and_measurements_are_fail_closed(self):
        for path, value in (("/td_attributes/debug", True), ("/td_attributes/debug", "false"),
                ("/tcb_status", "OutOfDate"), ("/collateral_expiration_status", "1"),
                ("/tcb_date", "2025-01-01T00:00:00Z"), ("/tcb_date", None),
                ("/tcb_date", "9999-99-99T99:99:99Z"),
                ("/quote/body/mr_td", "0" * 96), ("/quote/body/rtmr_2", "0" * 96)):
            claims = copy.deepcopy(self.claims)
            target = claims["submods"]["cpu0"]["ear_attester_claims"]["claims"]
            components = path.split("/")[1:]
            for component in components[:-1]: target = target[component]
            target[components[-1]] = value
            with self.subTest(path=path, value=value), self.assertRaises(d.Denied):
                self.verify(self.evidence(claims))

    def test_appraisal_policy_trust_claims_cpu_type_and_composed_devices(self):
        for change in ({"ear_status": "none"}, {"ear_appraisal_policy_ids": ["default"]},
                {"ear_trustworthiness_vector": {"hardware": 2, "executables": 3}},
                {"ear_trustworthiness_vector": {"hardware": True, "executables": 3, "configuration": 2}},
                {"ear_trustworthiness_vector": {"hardware": 2, "executables": 3, "configuration": 2, "file-system": 96}}):
            claims = copy.deepcopy(self.claims)
            claims["submods"]["cpu0"].update(change)
            with self.subTest(change=change), self.assertRaises(d.Denied): self.verify(self.evidence(claims))
        for tee in ("sample", "sev", "sgx", "snp"):
            self.cpu["ear_attester_claims"]["tee"] = tee
            with self.subTest(tee=tee), self.assertRaises(d.Denied): self.verify()
        self.cpu["ear_attester_claims"]["tee"] = "tdx"
        self.claims["submods"]["gpu0"] = copy.deepcopy(self.cpu)
        with self.assertRaisesRegex(d.Denied, "cpu_only"): self.verify()

    def test_tdx_current_tcb_is_checked_when_service_supplies_it(self):
        hardware = self.cpu["ear_attester_claims"]["claims"]
        hardware.update(tcb_status_current="UpToDate", tcb_date_current="2026-11-01T00:00:00Z")
        self.assertTrue(self.verify()["hardware"])
        hardware["tcb_status_current"] = "OutOfDate"
        with self.assertRaisesRegex(d.Denied, "current_tcb"): self.verify()
        hardware["tcb_status_current"] = "UpToDate"
        hardware.pop("tcb_date_current")
        with self.assertRaisesRegex(d.Denied, "current_tcb"): self.verify()

    def test_snp_verified_claim_mapping_and_svn_floors(self):
        policy = dict(self.policy, trustee_tee="snp", trustee_init_data_digest="c" * 64,
            trustee_measurements={"/measurement": "d" * 96},
            trustee_minimum_tcb={"bootloader": 3, "microcode": 8, "snp": 4, "tee": 0})
        attester = self.cpu["ear_attester_claims"]
        attester.update(tee="snp", init_data="c" * 64, claims={"measurement": "d" * 96,
            "policy_debug_allowed": False, "policy_migrate_ma": False,
            "reported_tcb_bootloader": 3, "reported_tcb_microcode": 8,
            "reported_tcb_snp": 4, "reported_tcb_tee": 0})
        d.check_policy(policy)
        self.assertEqual(self.verify(policy=policy)["tee"], "snp")
        for field, value in (("policy_debug_allowed", True), ("policy_migrate_ma", True),
                ("reported_tcb_microcode", 7), ("reported_tcb_snp", "4"), ("reported_tcb_tee", False)):
            before = attester["claims"][field]
            attester["claims"][field] = value
            with self.subTest(field=field), self.assertRaises(d.Denied): self.verify(policy=policy)
            attester["claims"][field] = before

    def test_sgx_measurement_kss_initdata_debug_and_little_endian_svn(self):
        hardware = self.configure_additional_platform("sgx")
        d.check_policy(self.policy)
        self.assertEqual(self.verify()["tee"], "sgx")
        # 0x0100 is 256, not 1; claim bytes are little-endian wire values.
        hardware["body"]["isv_svn"] = "0001"
        self.assertTrue(self.verify()["hardware"])
        self.reject_claim_mutations([
            ("/body/attributes.flags", "8700000000000000"),
            ("/body/attributes.flags", "0500000000000000"),
            ("/body/attributes.flags", "8400000000000000"),
            ("/body/attributes.flags", False), ("/body/isv_svn", "0200"),
            ("/body/config_svn", "0100"), ("/body/isv_svn", "3"),
            ("/body/mr_enclave", "0" * 64), ("/body/mr_signer", "0" * 64),
            ("/body/isv_prod_id", "0200"), ("/body/config_id", "0" * 128),
            ("/body/report_data", "0" * 128), ("/tcb_status", "OutOfDate"),
            ("/tcb_date", "2025-01-01T00:00:00Z"), ("/collateral_expiration_status", "1")])

    def test_azure_snp_has_explicit_string_and_base64_claim_mapping(self):
        self.configure_additional_platform("az-snp-vtpm")
        d.check_policy(self.policy)
        self.assertEqual(self.verify()["tee"], "az-snp-vtpm")
        self.reject_claim_mutations([
            ("/policy_debug_allowed", "true"), ("/policy_debug_allowed", False),
            ("/policy_migrate_ma", "true"), ("/reported_tcb_microcode", "7"),
            ("/reported_tcb_snp", 4), ("/reported_tcb_tee", False),
            ("/reported_tcb_snp", "04"), ("/reported_tcb_snp", "256"),
            ("/measurement", "d" * 96), ("/tpm/pcr11", "0" * 64),
            ("/tpm/pcr08", "0" * 64)])

    def test_azure_tdx_checks_guest_pcr_debug_module_and_tcb(self):
        self.configure_additional_platform("az-tdx-vtpm")
        d.check_policy(self.policy)
        self.assertEqual(self.verify()["tee"], "az-tdx-vtpm")
        self.reject_claim_mutations([
            ("/td_attributes/debug", True), ("/td_attributes/debug", "false"),
            ("/quote/body/mr_seam", "0" * 96), ("/tpm/pcr11", "0" * 64),
            ("/tcb_status", "OutOfDate"), ("/collateral_expiration_status", "1"),
            ("/tcb_date", "2025-01-01T00:00:00Z"), ("/tpm/pcr08", "0" * 64)])

    def test_azure_requires_contiguous_initdata_pcr_selection_and_quote_nonce(self):
        for tee in ("az-snp-vtpm", "az-tdx-vtpm"):
            hardware = self.configure_additional_platform(tee)
            for index in (0, 7, 8, 11):
                name = "pcr%02d" % index
                before = hardware["tpm"].pop(name)
                with self.subTest(tee=tee, pcr=name), self.assertRaises(d.Denied): self.verify()
                hardware["tpm"][name] = before
            self.reject_claim_mutations([("/tpm/pcr24", "0" * 64), ("/tpm/pcr03", "0" * 96)])
            self.cpu["ear_attester_claims"]["report_data"] = "0" * 96
            with self.assertRaisesRegex(d.Denied, "azure_report_data"): self.verify()

    def test_additional_platforms_require_workload_policy_context_and_signer(self):
        rogue = ec.generate_private_key(ec.SECP256R1())
        for tee in ("sgx", "az-snp-vtpm", "az-tdx-vtpm"):
            self.configure_additional_platform(tee)
            with self.subTest(tee=tee), self.assertRaisesRegex(d.Denied, "signer_untrusted"):
                self.verify(self.evidence(authority=rogue))
            with self.assertRaisesRegex(d.Denied, "runtime_binding"):
                self.verify(context=dict(self.context, nonce="0" * 64))
            for failure in ("missing", "image", "init-digest"):
                claims = copy.deepcopy(self.claims)
                cpu = claims["submods"]["cpu0"]
                if failure == "missing": cpu["ear_verifier_claims"].pop("init_data")
                elif failure == "init-digest": cpu["ear_attester_claims"]["init_data"] = "0" * 128
                else:
                    cpu["ear_verifier_claims"]["init_data"]["agent_policy_claims"]["containers"][0][
                        "OCI"]["Annotations"]["io.kubernetes.cri.image-name"] = "image:latest"
                with self.subTest(tee=tee, failure=failure), self.assertRaises(d.Denied):
                    self.verify(self.evidence(claims))

    def test_additional_platform_policy_requires_complete_measurements_and_floors(self):
        for tee in ("sgx", "az-snp-vtpm", "az-tdx-vtpm"):
            self.configure_additional_platform(tee)
            for name in self.policy["trustee_measurements"]:
                measured = dict(self.policy["trustee_measurements"])
                measured.pop(name)
                with self.subTest(tee=tee, missing=name), self.assertRaises(d.Denied):
                    d.check_policy(dict(self.policy, trustee_measurements=measured))
            with self.assertRaises(d.Denied):
                d.check_policy(dict(self.policy, trustee_init_data_digest="c" * 96))
        self.configure_additional_platform("sgx")
        for svn in (None, {"isv_svn": 3}, {"isv_svn": True, "config_svn": 2},
                    {"isv_svn": 65536, "config_svn": 2}):
            with self.assertRaises(d.Denied):
                d.check_policy(dict(self.policy, trustee_sgx_minimum_svn=svn))

    def test_azure_rest_builder_requires_version_two_hardware_evidence(self):
        for tee in ("az-snp-vtpm", "az-tdx-vtpm"):
            self.configure_additional_platform(tee)
            for version in (None, 0, 1, True, "2"):
                with self.subTest(tee=tee, version=version), self.assertRaisesRegex(d.Denied, "azure_evidence_version"):
                    d.trustee_attestation_request(self.context, self.session.exchange_public,
                        self.session.signing_public, self.policy, {"version": version}, "init")
            raw = {"version": 2, "hcl_report": "U1lOVEhFVElDX05PVF9IQVJEV0FSRQ==",
                "tpm_quote": {"signature": "00", "message": "00", "pcrs": ["0" * 64] * 12},
                "vcek" if tee == "az-snp-vtpm" else "td_quote": "U1lOVEhFVElD"}
            request = d.trustee_attestation_request(self.context, self.session.exchange_public,
                self.session.signing_public, self.policy, raw, "init")
            self.assertEqual(request["verification_requests"][0]["tee"], tee)
            # The ingress schema rejects legacy fields/types even with version=2;
            # otherwise upstream's untagged evidence enum could fall back to v0.
            for changed in (dict(raw, report=[0], quote={}), dict(raw, hcl_report=[0]),
                    dict(raw, tpm_quote={"pcrs": []}), dict(raw, cc_eventlog={})):
                with self.assertRaises(d.Denied): d.trustee_azure_evidence_v2(tee, changed)

    def test_policy_rejects_unpinned_keys_image_measurements_and_test_tee(self):
        for field, value in {"trustee_token_format": "auto", "trustee_tee": "sample",
                "trustee_signing_jwks": {"keys": []}, "trustee_measurements": {},
                "trustee_workload_images": ["supervisor:latest"], "trustee_init_data_digest": "",
                "trustee_trust_claims": {"hardware": [0]}, "trustee_minimum_tcb_date": "today",
                "trustee_policy_id": "", "audience": "", "require_gpu": True}.items():
            with self.subTest(field=field), self.assertRaises(d.Denied):
                d.check_policy(dict(self.policy, **{field: value}))
        key = public_jwk(self.authority)
        with self.assertRaisesRegex(d.Denied, "duplicate_key"):
            d.check_policy(dict(self.policy, trustee_signing_jwks={"keys": [key, key]}))

    def test_malformed_legacy_and_oversized_tokens_are_rejected(self):
        for token in (None, "x" * 65537, "a.b", "?.?.?", "W10.W10.",
                encoded(b'{"alg":"ES256","alg":"none"}') + ".e30."):
            with self.subTest(token=str(token)[:30]), self.assertRaises((d.Denied, ValueError)):
                self.verify(dict(self.evidence(), token=token))
        old = copy.deepcopy(self.claims)
        old["submods"]["cpu0"]["ear.veraison.annotated-evidence"] = old["submods"]["cpu0"].pop("ear_verifier_claims")
        with self.assertRaises(d.Denied): self.verify(self.evidence(old))

    def test_broker_releases_only_after_verification_and_consumes_challenge(self):
        broker = d.Broker(self.root / "broker", self.policy)
        try:
            request = broker.stage(self.context, {"parameters": {}}, {}, self.root / "sealed", self.controller)
            self.assertEqual(request["payload"]["context"], self.context)
            invalid = copy.deepcopy(self.claims)
            invalid["submods"]["cpu0"]["ear_attester_claims"]["claims"]["td_attributes"]["debug"] = True
            with self.assertRaises(d.Denied): broker.release(self.context["attempt_id"], self.evidence(invalid))
            self.assertEqual(broker.db.execute("SELECT status FROM attempts").fetchone()[0], "staged")
            envelope = broker.release(self.context["attempt_id"], self.evidence())
            self.session.receive_keys(envelope)
            self.assertEqual(len(self.session.keys), 64)
            with self.assertRaisesRegex(d.Denied, "challenge_consumed"):
                broker.release(self.context["attempt_id"], self.evidence())
            (self.root / "plain-output").mkdir()
            (self.root / "plain-output" / "result.json").write_text('{"count":3}')
            receipt = self.session.seal_result(self.root / "plain-output", self.root / "sealed-output", d.limits(self.policy))
            accepted = broker.accept_result(self.context["attempt_id"], receipt, self.root / "sealed-output", self.root / "accepted")
            self.assertEqual(d.read_json(Path(accepted["output_dir"]) / "result.json"), {"count": 3})
        finally:
            broker.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
