# External execution security in dsHPC 0.5.0

The default is an ordinary trusted local worker. External, Slurm and Kubernetes
execution now requires an administrator provisioned delegation policy and a pinned
supervisor signing identity. An unsigned scheduler success never registers files.
This is a breaking change: finish old external jobs with the old deployment or
resubmit them under the new policy. Do not copy a test key into a deployment.

## Trusted external workers

Set `delegation_python` to an absolute Python executable with `cryptography >=41`
and `delegation_policy_file` to an administrator owned JSON file in the typed
operator configuration. No Python dependency is needed for ordinary embedded
execution. A minimal trusted policy is:

```json
{
  "mode": "trusted",
  "production": true,
  "controller_private_key_file": "/etc/dshpc/keys/site-ed25519.pem",
  "supervisor_public_key": "BASE64_RAW_ED25519_PUBLIC_KEY",
  "lifetime_seconds": 900,
  "max_files": 128,
  "max_input_bytes": 268435456,
  "max_output_bytes": 268435456
}
```

Provision separate Ed25519 identities for the data node and trusted supervisor.
Private PEM files must have mode `0600`; the policy must not be group/world
writable. Keep supervisor private keys outside compute mounts, scripts, runner
configuration, argv values and environment variables. A key *filename* is accepted
only by the administrator's supervisor CLI, never sent to the computation.
The supervisor must independently pin the controller public key.
Choose `lifetime_seconds` to cover the bounded runtime and result-transfer budget;
an expired result is rejected even if the scheduler reports successful completion.

Before scheduling, dsHPC signs `delegation-request.json`. The context binds the
job, step, monotonic attempt, random attempt ID/nonce, runtime/input/parameter/
contract/policy digests and expiry. The supervisor validates this request,
executes the fixed approved runner with its declared contract, and produces
`delegation-result.json` after successful execution. A trusted supervisor can use:

```sh
python /installed/dsHPC/delegation/dshpc_delegation.py sign-result \
  --request /job/delegation-request.json \
  --controller-public BASE64_RAW_ED25519_PUBLIC_KEY \
  --signer-private /supervisor-only/identity.pem \
  --output /job/output --receipt /job/delegation-result.json
```

That command signs content identities; the administrator's supervisor remains
responsible for running the authorized request before signing. Signing arbitrary
files is not a proof of scientific correctness. An external host holding the
supervisor private key is trusted in this mode and can access runtime plaintext.
Signing provides authenticated provenance and transport integrity, not protection
against that trusted host's administrator.

The controller verifies signature, full context, expiry and the complete output
inventory. It rejects links, hardlinks, extra files, changed bytes and oversized
artifacts. It opens components without following links and copies verified bytes
into data-node-only quarantine. Registration and one-time receipt acceptance
share the controller transaction; duplicate or obsolete receipts cannot register.
Unknown or legacy external contexts fail closed. Runtime/cache identity includes
policy contents, so policy changes invalidate prior reuse eligibility.

## Optional confidential staging and broker

`mode: "confidential"` selects per-attempt independent input/output keys,
chunked AES-256-GCM encrypted inputs/private request, and sealed outputs. Public
objects have per-job opaque names. Output names and plaintext hashes are inside
an encrypted manifest; an Ed25519 signature covers the context and ciphertext
inventory. Chunk sizes, order, count, lengths and context are authenticated.
Random per-file salts and HKDF-SHA256 separate file/direction keys. The versioned
envelope format is specific to dsHPC and is not advertised as a standardized
streaming format.

Confidential jobs require `request_v1` runners and an administrator supplied
`bootstrap_command`. dsHPC rewrites the scheduled command to that bootstrap with
only the public request, ciphertext bundle and sealed output directory. It does
not send the legacy plaintext request to that command or fall back to trusted
execution. Selecting a confidential policy with an embedded backend is rejected
at submission and execution, including a changed deployment configuration.
The bootstrap transport adapter must transfer **only that bundle**;
never upload the enclosing step, input or controller directories. The local
verification/quarantine directory must not be shared with the external worker.

The Python module provides `Broker`, `SupervisorSession`, the R bridge and the
verifier extension interface. It does **not** provision a cloud VM, a TLS broker
service, an OCI image, protected guest scratch or guest network enforcement.
Deployment requires an approved measured supervisor image and a site-operated
endpoint-authenticated TLS adapter around `Broker.release()`. The broker directory
and wrapping key stay on the data node, outside all worker mounts. Its SQLite
state is single-host, uses bounded locking and rejects another host identity.
Job keys are encrypted at rest under a separate local wrapping key; backup and
access policy for that key belong to the site. No worker receives that key.

Inside the approved measured environment, `SupervisorSession` generates a fresh
RSA-3072 key-delivery identity and an Ed25519 output-signing identity. Its
`binding` is the SHA-256 of both public keys and the complete authorized context.
The bootstrap requests attestation for this binding and sends evidence to the
broker. After verification, the broker wraps both job keys using RSA-OAEP-SHA256,
with the binding as the OAEP label. Only this supervisor can unwrap them. The
challenge is consumed transactionally before release. A lost release response
requires a new attempt; retry does not replay a key release.

After controller registration commits, the broker acknowledges completion and
retires the stored key envelope. The controller's acceptance table remains the
source of truth if acknowledgment is interrupted; expired attempts do not count
against the pending quota. Opening the broker also clears expired key envelopes,
prunes tombstones after the configured `receipt_retention_seconds` (default one
day after expiry, maximum 30 days), and enforces `max_state_records` (default
10,000). Expired contexts remain invalid after pruning. SQLite can retain free
pages up to that bounded high-water mark. This is logical key retirement, not a guarantee of
physical erasure from filesystem snapshots or Python memory. A site must use
protected guest memory/encrypted scratch, disable cores/swap/debugging, constrain
runner egress inside the measured guest and enforce output/resource budgets.
The bootstrap is responsible for translating decrypted input descriptors into
its fixed runner request. It must not execute arbitrary decrypted shell text.

## Attestation verifiers

`Verifier.verify(evidence, context, policy, now)` returns a verified identity and
hardware assurance result. `register_verifier(name, factory)` installs trusted
Python extensions on the broker; jobs cannot install or choose plugins. The
broker uses only its stored policy/context, checks ephemeral key binding, and
rejects missing evidence, unsupported modes and superseded attempts.

* `simulated`: tests only, always labelled **SIMULATED / NO HARDWARE
  CONFIDENTIALITY**. Both the Python broker and R production mode reject it.
  Setting `production: false` in a policy cannot override operator production
  mode. An ordinary local process with encrypted staging is not a TEE.
* `google-confidential-space-tdx`: verifies an RS256 OIDC token against the pinned
  Google HTTPS JWKS endpoint with bounded retrieval and no redirects. It checks
  issuer, exact audience, token age/expiry, binding nonce, TDX/Intel identity,
  Secure Boot, production/debug status, stable OS image, approved workload
  digest/configuration and site TCB requirements. Token-selected key endpoints,
  unsupported JWT algorithms and missing claims fail closed.
* `trustee`: verifies a Trustee v0.23.0 AS EAR-04 token under locally pinned
  ES256 signing keys. It binds the full attempt and both supervisor keys, checks
  measured workload InitData/image inventory, approved TDX/SNP/SGX or Azure
  SNP/TDX vTPM measurements, TCB and debug restrictions. SGX requires an enforcing
  enclave supervisor; Azure requires a trusted v2-only AS ingress. See
  [Trustee protocol, configuration and deployment
  acceptance](TRUSTEE.md). The tests use synthetic signed evidence, not live
  Trustee or hardware quotes.
* `amd-sev-snp`: explicitly unavailable and denied. Parsing an SNP report without
  collateral/revocation/TCB and full measured workload verification would be
  misleading. Use the `trustee` path with an approved SNP workload chain and
  deployment validation instead of treating a bare SNP report as sufficient.

Confidential GPU jobs are denied until a composed CPU+GPU verifier and protected
transfer policy are implemented. CPU attestation cannot authorize plaintext GPU
upload. Trusted-worker GPU execution remains the ordinary deployment policy.

The production Google policy additionally requires:

```json
{
  "mode": "confidential",
  "production": true,
  "controller_private_key_file": "/etc/dshpc/keys/site-ed25519.pem",
  "broker_directory": "/var/lib/dshpc-broker/study-a",
  "bootstrap_command": "/usr/local/libexec/dshpc/confidential-bootstrap",
  "verifier": "google-confidential-space-tdx",
  "audience": "https://broker.example/attest",
  "image_digest": "sha256:REPLACE_WITH_APPROVED_64_HEX_IMAGE_DIGEST",
  "approved_args": ["/approved-supervisor"],
  "approved_env": {},
  "approved_swversion": ["REPLACE_WITH_APPROVED_VERSION"],
  "approved_service_accounts": ["worker@project.iam.gserviceaccount.com"],
  "minimum_tcb_evaluation_data_number": 1,
  "minimum_tcb_date": "REPLACE_WITH_SITE_TCB_FLOOR",
  "max_evidence_age": 120,
  "max_pending_jobs": 100,
  "lifetime_seconds": 900
}
```

Values are policy placeholders, not approved defaults. The supervisor sends its
64-character binding hash as the custom `eat_nonce`. It must generate and retain
its private keys itself. Pin approved launch arguments, public static environment,
OS revision, service accounts and current TCB requirements after reviewing the
actual image and provider advisories. Do not place secrets in attested environment
claims. The implemented claim checks follow Google's documented
[token claims](https://docs.cloud.google.com/confidential-computing/confidential-space/docs/reference/token-claims),
[validation endpoint](https://docs.cloud.google.com/confidential-computing/confidential-space/docs/reference/token-validation-endpoint-fields)
and [external-resource validation](https://docs.cloud.google.com/confidential-computing/confidential-space/docs/connect-external-resources).
Production/debug and image/configuration checks follow the
[attestation assertions](https://docs.cloud.google.com/confidential-computing/confidential-space/docs/reference/attestation-assertions).
Offline signed JWT fixtures exercise these checks; no real Google token has been
accepted in this release's local validation.

## Domain minimisation and disclosure

A domain authorizes and prepares each file before constructing a descriptor:

```r
roi <- dsHPC::ds_delegation_input(cropped_file,
  kind = "image",
  minimised = TRUE, crop = list(origin = c(10, 20, 30), size = c(32, 32, 16))
)
step <- dsHPC::ds_step_run_artifact("domain_roi_runner",
  params = list(scale = 2L), artifacts = list(image = roi)
)
```

The helper records a declared ROI and content digest; it does not crop, anonymise
or authorize data. Staging assigns a fresh opaque input name. The domain must
remove irrelevant identifiers/pixels and validate scientific outputs. Encryption
does not authorize transfer to another jurisdiction or make individual outputs
safe to disclose. dsHPC registers private artifacts; domain publication and
DataSHIELD aggregate gates still decide what analysts can receive. Existence,
duration, allocation size and ciphertext lengths remain visible to infrastructure.

## Bounded local validation and hardware work

```sh
PYTHONDONTWRITEBYTECODE=1 "$TEST_PYTHON" tests/delegation/test_protocol.py
DSHPC_TEST_PYTHON="$TEST_PYTHON" Rscript -e \
 'pkgload::load_all(); testthat::test_file("tests/testthat/test-delegation-integration.R")'
```

The integration test submits SDK jobs, dispatches through the external adapter,
transfers to a separate worker directory/process, reaps and registers authenticated
results in both trusted and simulated encrypted modes. It checks the expected
synthetic result, signature/AEAD tampering, zero registration on failure, and replay
rejection. Protocol tests also cover stale/substituted context and keys, consumed
challenges across broker restarts, invalid signed JWT claims, links, inventories,
quotas, and no plaintext publication after corrupted/truncated/appended ciphertext.
Tests use small synthetic inputs and remove their scratch directories.

Before private production delegation, run a real production Confidential Space
TDX image through the actual broker TLS/transport/bootstrap chain. Verify its live
claim shape, key provenance, image/launch restrictions, TCB policy and negative
matrix; test interruption, controller restart/acknowledgment, mount and guest
egress enforcement, protected scratch and numerical equivalence. Ordinary RunPod
CPU/GPU tests establish transport/runner compatibility only. Direct SNP and
confidential GPU support remain fail-closed implementation work; the Trustee SNP
path requires its own live acceptance as described in [TRUSTEE.md](TRUSTEE.md).
