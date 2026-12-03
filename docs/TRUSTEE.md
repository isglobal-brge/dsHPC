# Optional Trustee attestation

`verifier: "trustee"` lets the existing dsHPC confidential broker consume a
signed result from the Confidential Containers Attestation Service (AS).
The Google verifier and ordinary trusted execution remain available. No Trustee
server, Python dependency or attestation configuration is needed for an ordinary
embedded installation. The existing delegation setup, bootstrap, encrypted
staging and DataSHIELD result gates remain as described in [DELEGATION.md](DELEGATION.md).

The adapter targets **Trustee v0.23.0**, commit
`564a3ba51eaedd4734e88e1883a905dd780ee45b`, using its EAR draft-04 token format.
That release changed the EAR format. Older `ear.veraison.annotated-evidence`
tokens are deliberately rejected; a future format needs a reviewed adapter and
fixtures, not automatic claim-path guessing.
[Upstream release](https://github.com/confidential-containers/trustee/releases/tag/v0.23.0),
[EAR JSON field serialization](https://github.com/veraison/rust-ear/blob/v0.6.0/src/appraisal.rs).

## Protocol and trust boundary

This integration uses Trustee's **AS REST endpoint**, with dsHPC retaining its
one-attempt authorization and job-key broker. It does not reimplement the KBS
RCAR handshake. KBS uses its own challenge and TEE key to issue an attestation
token and return encrypted resources. An ordinary KBS session token does not
bind the dsHPC context and output signing key and therefore cannot be substituted
here. Sites may continue using KBS for their other resources.
[KBS protocol](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/kbs/docs/kbs_attestation_protocol.md).

The measured supervisor follows these steps:

1. Validate the controller-signed request and construct `SupervisorSession` in
   protected guest memory. This generates the RSA delivery key and Ed25519 result
   key. Their private parts must never be supplied by the host or AS.
2. Obtain `runtime = trustee_runtime_data(context, exchange_public,
   signing_public, policy)`. Compute `SHA384(canonical(runtime))` and collect
   **real TEE evidence** with those report-data bytes, using the platform's
   required field padding. The object contains only a protocol identifier,
   broker audience and the digest of the complete dsHPC context and both keys.
3. Use `trustee_attestation_request(...)` to construct the standard AS request.
   POST it to the site's fixed HTTPS `/attestation` endpoint through its
   authenticated transport. Send the actual evidence JSON encoded as base64url
   without padding, `runtime_data.structured`, `runtime_data_hash_algorithm:
   "sha384"`, `init_data.init_data_toml`, and one approved `policy_ids` entry.
   The helper does not collect evidence or make a network request. The transport
   must enforce TLS, a bounded timeout (recommended five seconds), a 64 KiB
   response limit, and refuse redirects; tokens must not enter argv or logs.
4. Forward the returned token as `session.evidence(token)` to the site's
   authenticated dsHPC `Broker.release(attempt_id, evidence)` endpoint.
5. The broker verifies it, consumes the challenge transactionally, and encrypts
   job keys to the attested RSA key. The supervisor receives keys, decrypts only
   inside the measured environment, runs the approved request, and seals outputs.
   The existing controller verifies and registers the result once.

The request builder follows the pinned REST implementation, where `init_data`
is a sibling of `runtime_data`. The AS validates the supplied report-data and
InitData against the hardware evidence before including their parsed values in
the token. It is not sufficient for a worker to place the expected strings in
an otherwise unrelated quote.
[REST request implementation](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/bin/restful/mod.rs),
[verified claim transformation](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/claims.rs).

Trustee signs these tokens with ES256 and includes its public JWK in the header.
dsHPC checks that key against the administrator's local `trustee_signing_jwks`;
the embedded key or its certificate hints never establish trust. The broker
performs no key-discovery request. A persistent AS signing key is needed because
an unconfigured AS generates an ephemeral one. Provision pins through an
authenticated administration channel, rotate them explicitly, and remove old
pins after outstanding jobs expire.
[AS signer implementation](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/broker.rs).

## Policy configuration

Add these fields to the ordinary confidential delegation policy. All replacement
values below require site review; this example cannot pass validation as written.
Configuration and keys stay on the data node. Analysts never choose these fields.

```json
{
  "mode": "confidential",
  "production": true,
  "controller_private_key_file": "/etc/dshpc/keys/site-ed25519.pem",
  "broker_directory": "/var/lib/dshpc-broker",
  "bootstrap_command": "/usr/local/libexec/dshpc/trustee-bootstrap",
  "verifier": "trustee",
  "image_digest": "sha256:REPLACE_WITH_64_HEX_SUPERVISOR_DIGEST",
  "audience": "https://broker.example/attest",
  "trustee_token_format": "trustee-0.23.0-ear-04",
  "trustee_issuer": "https://trustee.example",
  "trustee_build": "attestation-service 0.23.0",
  "trustee_signing_jwks": {
    "keys": [{
      "kty": "EC", "crv": "P-256", "alg": "ES256",
      "x": "REPLACE_WITH_BASE64URL_32_BYTE_X",
      "y": "REPLACE_WITH_BASE64URL_32_BYTE_Y"
    }]
  },
  "trustee_policy_id": "dshpc_REPLACE_WITH_POLICY_CONTENT_DIGEST",
  "trustee_tee": "tdx",
  "trustee_init_data_digest": "REPLACE_WITH_HARDWARE_BOUND_INIT_DATA_HEX",
  "trustee_workload_images": [
    "registry.example/dshpc/supervisor@sha256:REPLACE_WITH_64_HEX_SUPERVISOR_DIGEST"
  ],
  "trustee_trust_claims": {
    "hardware": [2], "executables": [3], "configuration": [2]
  },
  "trustee_measurements": {
    "/quote/body/mr_td": "REPLACE_WITH_96_HEX",
    "/quote/body/mr_seam": "REPLACE_WITH_96_HEX",
    "/quote/body/rtmr_1": "REPLACE_WITH_96_HEX",
    "/quote/body/rtmr_2": "REPLACE_WITH_96_HEX"
  },
  "trustee_minimum_tcb_date": "REPLACE_WITH_YYYY-MM-DDTHH:MM:SSZ",
  "max_evidence_age": 120,
  "lifetime_seconds": 900
}
```

Select the AS issuer/build values from the reviewed deployment configuration;
the example build string requires setting the AS `build_name` to that value.
Use an ASCII audience so the report-data JSON has identical byte encoding in the
supervisor and AS.
The build field is an asserted service identifier, not a binary measurement;
pin and validate the deployed AS container separately. Trustee exposes issuer,
build, signer and token-lifetime settings.
[AS configuration structure](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/mod.rs).

The mapping is deliberately explicit:

| dsHPC requirement | Signed EAR-04 location / decision |
| --- | --- |
| Trusted AS identity | ES256 signature under a local P-256 pin; exact `iss`, `eat_profile`, `ear_verifier_id` |
| Fresh, intended attempt | Bounded integer `iat`/`exp`; `submods.cpu0.ear_verifier_claims.runtime_data` equals the expected audience/context/key binding |
| Approved AS appraisal | Overall and CPU `ear_status` are `affirming`; exact one-element `ear_appraisal_policy_ids`; required trust values equal the site's allowed values |
| Effective workload policy | `ear_attester_claims.init_data` equals the pinned measured InitData digest |
| Workload image inventory | `ear_verifier_claims.init_data.agent_policy_claims.containers[*].OCI.Annotations["io.kubernetes.cri.image-name"]` exactly matches `trustee_workload_images`, including all sidecars; every reference has a digest |
| Measured runtime | Every `trustee_measurements` path matches inside `ear_attester_claims.claims` |
| TDX debug and TCB | `td_attributes.debug` is JSON `false`; `tcb_status` is `UpToDate`; `collateral_expiration_status` is string `"0"`; TCB date meets the site floor; any supplied current-TCB fields must also pass |
| SNP debug and TCB | `policy_debug_allowed` and `policy_migrate_ma` are JSON `false`; reported SVN fields meet the site's four integer floors |
| SGX debug and TCB | Little-endian `body["attributes.flags"]` has DEBUG clear and INITTED/KSS set; `body.isv_svn`/`config_svn` meet site floors; the same Intel TCB/collateral/date checks apply |
| Azure vTPM guest identity | Quoted `tpm.pcr11` matches the reviewed guest image; `pcr08` equals pinned measured InitData; PCRs 0–8 must all be present |
| Azure SNP debug and TCB | Debug/migration fields are exactly the strings `"false"`; decimal-string SVNs meet the four floors |
| Azure TDX debug and TCB | The same TDX boolean debug, Intel TCB/collateral/date checks apply, with guest PCR and module measurements |

These are adapter checks against Trustee's signed interpretation of vendor
evidence. The upstream claim catalogue describes the underlying hardware fields;
the AS remains responsible for quote signatures, endorsement/collateral validation
and supported platform verification.
[TCB claim catalogue](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/docs/tcb_claims.md).

For `trustee_tee: "snp"`, replace `trustee_measurements` with the mandatory
`{"/measurement": "REPLACE_WITH_96_HEX_LAUNCH_MEASUREMENT"}` and provide
`trustee_minimum_tcb` with integer `bootloader`, `microcode`, `snp`, and `tee`
floors (0–255). TDX's date field is then unused. Extra measurement entries are
permitted when they identify a 48-byte hex measurement. `trustee_init_data_digest`
is the emitted hardware field: 96 hex characters for TDX, 64 for SNP, 128 for
SGX, or the 64-character PCR8 value for Azure vTPM. It includes any platform
padding or PCR extension, rather than always being a plain file hash. The direct
`amd-sev-snp` verifier remains unavailable; Trustee is the implemented route for
SNP. This does not claim that every SNP generation or deployment configuration
has been validated here. The selected upstream verifier and site policy must
cover the actual hardware, including any additional generation-specific TCB.

### SGX enclave deployment

For `trustee_tee: "sgx"`, provide these replacements alongside the common signer,
image inventory, InitData and Intel minimum-TCB-date settings:

```json
{
  "trustee_measurements": {
    "/body/mr_enclave": "REPLACE_WITH_64_HEX_ENCLAVE_MEASUREMENT",
    "/body/mr_signer": "REPLACE_WITH_64_HEX_SIGNER_MEASUREMENT",
    "/body/isv_prod_id": "REPLACE_WITH_4_HEX_LITTLE_ENDIAN_PRODUCT_ID"
  },
  "trustee_sgx_minimum_svn": {"isv_svn": 3, "config_svn": 2}
}
```

The SVN numbers are illustrative deployment floors. The adapter interprets
the two-byte SVN fields and eight-byte flags as little-endian hex; malformed
values fail. Extra SGX measurement pins accept bounded even-length hex, including
literal-dot paths such as `/body/attributes.xfrm`. Trustee's SGX path verifies
a v3 quote and binds supplied runtime data to REPORT_DATA and InitData to
CONFIGID. Its claim generator exposes the raw fields.
[SGX verifier](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/sgx/mod.rs),
[SGX claim schema](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/sgx/claims.rs),
[Intel attribute definitions](https://github.com/intel/linux-sgx/blob/sgx_2.26/common/inc/sgx_attributes.h).

This mapping requires a measured **enclave-resident supervisor**, with KSS
CONFIGID bound to the reviewed InitData and an enclave runtime that enforces its
image/argv/environment/mount policy. The report binds the generated keys to that
supervisor. It is not enough to quote a generic enclave that signs caller-selected
keys while the job runs in an ordinary host process: that would release patient
data to the host. A site whose SGX runtime cannot supply CONFIGID or enforce the
InitData policy needs an enclave launcher/policy-enforcement extension before
using this profile. An alternative mapping may bind an immutable manifest through
MRENCLAVE, but needs a reviewed verifier extension; this adapter never substitutes
an unverified host image name. dsHPC does not install an enclave runtime.

### Azure cloud vTPM deployment

Two explicit platform values are available: `az-snp-vtpm` and `az-tdx-vtpm`.
They use the same common image inventory and context/key binding. Configure:

| Platform | Mandatory `trustee_measurements` entries | TCB settings |
| --- | --- | --- |
| `az-snp-vtpm` | `/measurement`: standard base64 of the 48-byte SNP launch measurement; `/tpm/pcr11`: 64 hex characters | `trustee_minimum_tcb` with integer `bootloader`, `microcode`, `snp`, `tee` floors |
| `az-tdx-vtpm` | `/quote/body/mr_td`, `/quote/body/mr_seam`: 96 hex characters each; `/tpm/pcr11`: 64 hex characters | `trustee_minimum_tcb_date` |

Additional `/tpm/pcr00` through `/tpm/pcr23` pins are supported. Pin PCR11 only
after establishing that the measured boot chain covers the enforcing guest and
supervisor; a boot measurement of an otherwise mutable general-purpose VM is
insufficient. Cloud SNP's measurement encoding and string-valued boolean/SVN
fields differ from bare SNP. Azure TDX includes Intel quote/TCB claims and TPM
PCRs. The upstream default policy illustrates a PCR11 executable appraisal.
[Azure SNP claims and validation](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/az_snp_vtpm/mod.rs),
[Azure TDX validation](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/az_tdx_vtpm/mod.rs),
[upstream executable appraisals](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/ear_default_policy_cpu.rego).

Use SHA256 InitData and set `trustee_init_data_digest` to
`SHA256(32 zero bytes || InitData SHA256 bytes)`, the PCR8 value emitted by
this release. Collect PCRs 0–8 and 11 (a full 0–23 quote is acceptable).
The adapter rejects a sparse selection missing any of 0–8 because this pinned
upstream implementation verifies InitData against vector position 8, then emits
named PCRs from the selection. Accepting a differently indexed value could
separate the supplied policy from the actual measured policy. This is a privacy
restriction until an upstream fix and new profile are reviewed.
[PCR extraction and InitData verification](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/az_snp_vtpm/mod.rs).

Azure deployments additionally require a **v2-only AS ingress**. The protected
supervisor supplies the SHA384 runtime digest as both TPM quote nonce and HCL
user-data. In this upstream version, v2 evidence triggers the HCL user-data
binding; older formats remain accepted by the upstream enum. The EAR does not
retain the evidence version, so the broker cannot independently prove this
extra check occurred from the signed token.
[Azure evidence formats](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/az_snp_vtpm/compat.rs),
[HCL runtime binding](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/az_tdx_vtpm/mod.rs),
[EAR claim transformation](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/claims.rs).

The request builder calls `trustee_azure_evidence_v2(tee, evidence)`, a strict
schema gate also provided for the **trusted AS ingress** to apply to each decoded
Azure evidence object before forwarding it. It requires integer `version: 2`,
the exact v2 fields/types and bounded TPM PCRs; legacy extras such as `quote` or
`report` fail. Checking only the version number is insufficient because upstream
can fall back to its untagged v0 variant. Run this gate within the AS trust
boundary, enforce the fixed dsHPC policy selection, and expose no bypass endpoint
under the pinned signer. A supervisor-side call alone does not enforce ingress.
Test that v0/v1, malformed v2 and mixed-version bodies never obtain a token.
Sites may instead deploy an AS build that emits and verifies an explicit
evidence-version claim, with a corresponding reviewed dsHPC profile.
[Azure TDX compatibility parser](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/deps/verifier/src/az_tdx_vtpm/compat.rs).

A plain TPM/vTPM quote from an ordinary VM provides no approved confidential
execution boundary for decrypted patient data in this profile. It is therefore
not accepted as a substitute for Azure's SNP/TDX-backed path. Other cloud vTPM
services need a documented confidential-guest root of trust, verified PCR and
freshness binding, an enforcing measured supervisor and a separate schema mapping.

The AS policy is an administrator capability configuration, not a per-study
registration. Use a reviewed, immutable policy ID, preferably including the Rego
content digest. For request ID `dshpc_<digest>`, Trustee evaluates
`dshpc_<digest>_cpu`; the token records the base ID. This version does not emit a
Rego content hash in the EAR. Control AS policy updates and keep the deployed
policy bytes/digest with the installation record; a signed ID alone cannot prove
the bytes behind it. The adapter additionally checks measured workload and TCB
values locally.
[AS policy selection and token issuance](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/broker.rs).

Configure the AS Rego policy to require approved guest measurements, the measured
InitData, appropriate vendor TCB and debug restrictions, and to issue the three
allowed trust-claim values only on success. Its deny/default values must not be
in the broker's allowed sets. The upstream CPU policy illustrates these checks
and reference-value lookup; review it for the site's runtime instead of accepting
all of its platform branches.
[Upstream CPU policy](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/ear_default_policy_cpu.rego).

An image name in runtime data is always an untrusted assertion. Even an image
annotation inside measured InitData needs a guest runtime that enforces the
corresponding policy. Approve the complete InitData digest only after verifying
that the measured Kata/guest stack enforces image content integrity, arguments,
environment, mounts and executable restrictions. The default upstream identifier
extraction reads the image references from Kata policy data; it does not by itself
create an image-signature policy. This is why this adapter requires both the
measured policy digest and the complete image inventory.
[Upstream workload identifier extraction](https://github.com/confidential-containers/trustee/blob/564a3ba51eaedd4734e88e1883a905dd780ee45b/attestation-service/src/ear_token/ear_default_policy_cpu.rego).

## Fail-closed behavior and deployment acceptance

Unsupported token algorithms/formats, unknown signers, duplicate JSON keys,
expired tokens, missing claims, wrong policy/TEE/image/measurement, enabled
debugging, inadequate TCB, substituted public keys, and wrong contexts all stop
key release. The broker returns no job keys and leaves the staged attempt
unconsumed on a verification failure. A successful release is one-shot. The
verifier permits a single CPU appraisal (`tdx`, `snp`, `sgx`, `az-snp-vtpm` or
`az-tdx-vtpm`) and refuses `sample`, unmapped TEEs, and composed GPU/device tokens.
Adding a platform requires its own reviewed mapping. The simulated verifier
remains development-only.

Before a private deployment, administrators must provide:

- A pinned Trustee deployment and persistent signer, approved reference values,
  protected AS policy administration, current collateral and vendor verification
  support; fail when collateral cannot be validated.
- A measured supervisor and enforcing guest policy, hardware-bound InitData,
  genuine attester support for the requested report data, TLS/authenticated
  transports, bounded retries/timeouts and confidential guest scratch.
- Guest-side egress and mount restrictions, no swap/core/debug access, and no
  plaintext transfer to an unattested accelerator. The general dsHPC runner
  contract and resource/output limits still apply.
- A live acceptance run against the site's selected TDX, SNP, SGX or Azure
  confidential guest/enclave. Azure requires the trusted v2 ingress above;
  SGX requires the enclave-resident policy-enforcing supervisor. Repeat the
  negative matrix with wrong image, runtime, InitData, signer, nonce, TCB and
  debug mode; exercise AS/collateral outages, stale responses, interruption,
  broker restart and output acceptance. Record the pinned artifacts and live
  claim shape with the deployment's private installation evidence.

Patient-level inputs and derived files remain inside the governed site/approved
confidential execution boundary and return to server-side quarantine. Attestation
does not authorize analyst disclosure. Tokens and complete evidence remain
private; the stored verification receipt contains only verifier/TEE, image digest,
policy ID, token format and signer digest. Existing domain minimisation and
DataSHIELD aggregate gates still decide publication.

## Bounded local tests

```sh
PYTHONDONTWRITEBYTECODE=1 "$TEST_PYTHON" -m unittest discover \
  -s tests/delegation -p 'test_*.py' -v
```

`test_trustee.py` uses a clearly marked synthetic EAR-04 JSON fixture and fresh
test ES256 keys. It exercises cryptographic signature checks, exact policy and
claim mapping for all five platforms, SGX byte order/debug/KSS/SVN checks, cloud
PCR selection and claim types, the v2 ingress schema, the AS request shape, and a complete broker key-release/sealed
result acceptance cycle. The existing protocol tests retain Google and simulated
coverage. These tests run without network access and create only temporary small
files. They do **not** run Trustee, validate a real quote, or establish hardware
confidentiality; live deployment acceptance remains necessary.
