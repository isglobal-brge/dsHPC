# Optional standard provenance

`ds_export_provenance()` is a trusted server-package API. No new DataSHIELD
method or client argument is installed. Sites that do not call it need no
signer, Python dependency, extra service or provenance storage. The existing
queue, DAG, cache, domain authorization and publication gates still apply.

An export is a new private directory containing four small files:

* `ro-crate-metadata.json`: a Workflow Run RO-Crate graph with the workflow,
  execution, input/output SHA-256 identities, runner software and version,
  approved parameters and builder.
* `run.json`: a bounded, sanitized run snapshot used to cross-check the graph.
* `provenance.json`: an in-toto Statement v1 with a SLSA provenance v1 predicate.
* `provenance.dsse.json`: that exact statement in an Ed25519-signed DSSE envelope.

The graph uses RO-Crate 1.3, Workflow RO-Crate 1.1 and Workflow/Process Run
profiles 0.6. `mainEntity` is the private durable workflow specification,
identified by the SHA-256 of its exact stored JSON bytes; `CreateAction`
references it as `instrument`. Input and output entities have opaque aliases.
The full workflow and data remain on the authorized data node. Opaque URIs
deliberately do not implement automatic downloads: the specification's
recommendation for directly retrievable external files is not followed because
these files may contain patient data. This is a metadata export, not a
self-contained executable archive. The selected profile requirements and
external-file recommendations are published in
[Workflow Run Crate](https://www.researchobject.org/workflow-run-crate/profiles/workflow_run_crate/),
[Process Run Crate](https://www.researchobject.org/workflow-run-crate/profiles/process_run_crate/),
[Workflow RO-Crate](https://about.workflowhub.eu/Workflow-RO-Crate/), and
[RO-Crate data entities](https://www.researchobject.org/ro-crate/specification/1.3/data-entities.html).

The statement records output **byte** digests as subjects; directory-manifest
digests are not mislabeled as file digests. Both metadata files are additional
subjects, so their contents are signed too. Dependencies include declared and
staged input digests, runner-definition digests, pinned OCI image digests,
pipeline-bundle digests when applicable, the workflow digest and the sealed
runtime identity/revision. Names and filesystem paths are not exported. A
runner-definition digest identifies the approved configuration, not a separate
claim that every executable on a native host was measured. An OCI image digest
is the configured immutable identity; the builder remains responsible for
faithfully running it. This uses the
[in-toto Statement](https://github.com/in-toto/attestation/blob/main/spec/v1/statement.md)
and [SLSA v1 predicate](https://slsa.dev/spec/v1.2/build-provenance) field models.

## Privacy and scope

The export is **server-side, private provenance**, including when the job has
published an opaque domain reference. Digests can support linkage or guessing,
and timings, workflow structure and the presence of files can be sensitive.
Nothing marks these files client-safe. They must not be returned from a generic
aggregate method, uploaded, or attached to an analyst result without the domain's
normal disclosure review. Patient-level derived output remains server-side.

Parameter values are omitted by default. ``public_parameters = list(`1` =
"threshold")`` includes only that step's explicitly reviewed scalar. The helper
also refuses common secret/patient identifier field names, but that is a
secondary check: only the domain can decide whether a value is safe. Names of
omitted parameters, raw specs, source filenames, resource IDs, owner IDs, logs,
environment variables, capabilities and keys are never copied. The workflow
digest commits to the private spec without revealing its contents. This
privacy choice means the export does not assert complete reproducibility or any
SLSA assurance level; SLSA distinguishes format fields, completeness and builder
trust in its [provenance specification](https://slsa.dev/spec/v1.2/build-provenance).

Input coverage comes from typed artifact descriptors and staged request_v1
inputs, including upstream files. Domains using a legacy resource/database
resolver must declare the immutable resolved file as an input to capture its
byte identity. Export does not guess whether arbitrary parameter strings are
paths or re-query changing resources. All retained registered output trees are
verified, including their membership, before export. Failed/cancelled terminal
jobs can also export the outputs that actually registered; no success is implied.

`publication_step` must identify a completed publication. Its export binds the
publication idempotency key and the **whole job's registered file lineage**.
It does not invent a checksum for an opaque domain reference or hash a remote
asset that dsHPC did not register. A domain that transforms bytes during commit
must register/verify those final bytes in its own provenance chain before
claiming the same subject identity. The export should run after durable terminal
completion, not from inside the publisher callback's database transaction.

## Administrator setup and trusted domain integration

Provision Python 3 with `cryptography` only on sites using signing. Generate a
dedicated Ed25519 key, restrict the private PEM to the controller identity with
mode 0600, and distribute the public PEM plus the approved builder URI through
an independent trusted channel. Do not mount the signing key into compute
containers, place it in an analyst session, or reuse a supervisor signing key.
Keep output directories private (parent mode 0700 or 0770 without public access).
The helper creates mode-0700 bundles and mode-0600 files, rejects links and
hardlinks, and will not overwrite an existing export. Export is bounded by the
existing control-command size limit, a 60-second command timeout, and bounded
metadata reads. No network request is performed.

The following is **installed domain-package code**, not an analyst script:

```r
signer <- dsHPC::ds_provenance_signer(
  private_key_file = site_provenance_key,
  builder_id = "https://research.example.org/builders/dshpc",
  python = site_python
)

# Only after domain authorization and terminal job/publication reconciliation:
dsHPC::ds_export_provenance(
  job_id = private_job_id, destination = new_private_export_directory,
  required_label = "dsImaging", signer = signer,
  public_parameters = list(), publication_step = completed_publication_index
)

dsHPC::ds_verify_provenance(
  directory = new_private_export_directory,
  public_key_file = independently_trusted_public_key,
  python = site_python,
  expected_builder = "https://research.example.org/builders/dshpc",
  artifacts = c(output_001 = authorized_registered_output_path)
)
```

Both job and publication exports use the same API; omit `publication_step` for
a job export. Inspect the signed manifest to map its neutral aliases to the
corresponding files inside trusted domain code. The optional `artifacts` mapping
accepts input or output aliases and hashes actual files. Without it, verification
authenticates the recorded identities but does not check stored artifact bytes.

Verification requires an independently selected public key **and** expected
builder URI. It verifies the signature over DSSE pre-authentication encoding,
the statement type/build type, all bundle members and their digests, and exact
agreement between the graph, sanitized snapshot and statement. `keyid` is only
a hint; the authenticated signer identity is the SHA-256 of the supplied key's
SubjectPublicKeyInfo DER encoding. The protocol is the published
[DSSE signing/verification protocol](https://github.com/secure-systems-lab/dsse/blob/master/protocol.md),
and pinning signer-builder pairs follows
[SLSA builder verification](https://slsa.dev/spec/v1.2/build-provenance#builder).
The helper does not certify arbitrary RO-Crates, scientific validity, hardware
attestation or a SLSA level.

Export requires the current sealed runtime definition to match the job's
recorded runtime identity. Export before retiring a runtime. Old jobs lacking
that identity fail closed instead of being assigned today's runner identity.
Configured container images must be digest-pinned for export. Native jobs have
no invented image digest. Retention and key rotation remain site operations;
retain old trusted public keys when historic signatures must remain verifiable.

## How dsImaging will call it

No dsImaging changes are included here. Its later migration should:

1. Keep input minimisation, resource authorization, patient/cohort validation and
   publication gates in dsImaging. Use typed file inputs and pinned runners.
2. In its trusted completion/reconciliation path, retain the private job ID,
   wait for terminal publication, and call `ds_export_provenance()` with the
   exact domain label and optional publication step. Persist the returned private
   bundle location beside the committed generation, keyed idempotently by the
   publication identity. On retry, verify the existing bundle and match its
   signed invocation/publication identity to the expected job before reuse.
   Never overwrite an existing export.
3. Keep the signer/configuration in the prepared site capability. Start with an
   empty parameter allowlist. Add only reviewed scientific settings, never resource
   credentials, patient rosters, source paths or subject-specific values.
4. Verify provenance and actual file digests on domain reuse, alongside fresh
   Resource authorization. Signature validity alone is not permission to read.
5. Continue returning only the existing opaque reference and gated aggregate
   results through client functions. Analyst scripts need no paths, keys or new
   provenance parameters.

## Build type v1

The `buildType` URI identifies this dsHPC export mapping. `externalParameters`
is an object keyed by `step_N`, containing only approved scalar parameter values.
`internalParameters` records `parameterDisclosure`, terminal `state`, optional
publication key and authenticated `signerKeyId`. Dependencies use neutral names
(`input_NNN`, `runner_N_definition`, `runner_N_image`, `runner_N_bundle`,
`workflow`, `runtime_contract`, `runtime_revision`) with SHA-256 digests. Subjects
are `output_NNN`, `run.json` and `ro-crate-metadata.json`. The builder URI is a
site-selected trust identity, not a user identity. Invocation IDs hash the opaque
job ID; publication keys use dsHPC's idempotency-key derivation.

Re-execution requires the authorized private workflow spec, matching installed
runner definitions/runtime and input bytes on the site; this export alone cannot
reconstruct excluded values. A trusted domain submits that spec through
`ds_submit()` after fresh authorization. Synthetic complete examples are generated
by `tests/provenance/test_provenance.py` and the exported R API integration test
`tests/testthat/test-provenance.R`; they exercise signature and metadata/content
tampering, independent key/builder pinning, secret omission, publication selection,
permissions, links, legacy/runtime checks and ordinary optional behavior.
