# dsHPC 0.5.0

dsHPC is the durable execution runtime and server-package SDK for DataSHIELD.
Domain packages authorize requests, declare approved runners and validate
scientific results. dsHPC schedules durable work, verifies output integrity
and exposes disclosure-safe logical tracking through dsHPCClient.

Start with [SDK.md](SDK.md) and the vignette `runner-in-ten-minutes` to write a
runner, register it, submit a job and observe completion. The SDK builders are
exported R functions for installed server packages; they are not DataSHIELD
submission methods. The retired generic `hpcSubmitDS()` and
`hpcLoadOutputDS()` methods continue to fail closed.

## A short developer path

```r
runner <- dsHPC::ds_runner("dsExample_qc", command = "python",
  args = c("/opt/dsexample/qc.py", "--request", "{request_file}",
           "--output", "{output_dir}"),
  params = list(threshold = dsHPC::ds_param("number", min = 0, max = 1)),
  outputs = list(metrics = dsHPC::ds_output("metrics.json", "json", "qc_v1")))
# Registration and submission run inside the installed domain package.
dsHPC::register_dshpc_runner(runner)
job <- dsHPC::ds_job(label = "dsExample", visibility = "global",
  steps = list(dsHPC::ds_step_run_artifact("dsExample_qc",
    params = list(threshold = 0.5))))
handle <- dsHPC::ds_submit(job, session_env = owner_env)
```

The approved script receives a private JSON request and an output directory.
Typed contracts check parameters, input/output roles, required files and
content hashes. Shell runners and inline interpreter execution are rejected.
Runners receive narrow job mounts and no parameter values or credentials in
their environment. See [SDK.md](SDK.md) for input staging, named DAG outputs,
v2 publishers and synthetic in-process testing.

## Deployment

Install into an operator-owned R library with `R CMD INSTALL`. Configure does
not download dependencies or rewrite profiles. Production workers read an
explicit administrator-owned YAML/JSON file selected by `DSHPC_CONFIG_FILE`.
Autostart defaults off; submitting work does not start a worker when disabled.
Run the supplied worker under supervision with the same configuration as the
controller. See [deployment instructions](docs/DEPLOYMENT.md), the
[worker configuration example](inst/config/worker.yml), and the supplied
[systemd unit](inst/systemd/dshpc-worker.service).

SQLite WAL state belongs to **one host**. Multiple sessions and processes on
that host may share a trust-domain directory; different hosts must not mount
one SQLite home over NFS or another network filesystem. Separate studies with
incompatible permissions require separate state and OS boundaries. See the
[supported topology rules](docs/TOPOLOGY.md).

Embedded, Slurm, external-worker and Kubernetes execution retain the same
server-built job model. Backend/scheduler commands have finite timeouts.
Containers mount only staged inputs read-only and the job's own output
writable. Network access defaults off. Kubernetes uses a deny policy,
restrictive security context and no service-account token. A backend must
prove the requested isolation contract or fail closed; unit tests do not
replace live platform isolation tests.

Optional standard integrations are available without changing the analyst API:
[scheduler templates](inst/schedulers/README.md) for PBS/Torque, SGE/UGE, LSF,
HTCondor and AWS Batch; [pinned pipeline runners](docs/PIPELINE_RUNNERS.md) for
Nextflow, Snakemake and MONAI Application Packages;
[Trustee attestation](docs/TRUSTEE.md); and
[signed Workflow Run RO-Crate/in-toto/SLSA provenance](docs/PROVENANCE.md).
They install or contact no engine, scheduler, cloud service or signer by default.

## Integrity, delegation and confidentiality

Registered output includes a content SHA-256, verified before reuse and
materialization. Old registry rows without a digest cannot silently become
trusted reusable data. Runtime, runner and input identities remain explicit;
see [integrity and migration](docs/INTEGRITY.md).

Ordinary execution on a trusted worker remains the default. Delegated results
require an authenticated manifest bound to job, step, attempt and runtime;
tampering and replay are rejected before registration. A supervisor signature
establishes trusted-worker origin, not hardware confidentiality.

Optional confidential delegation encrypts staged inputs with per-job keys and
uses a site-owned key broker with pluggable attestation verification. The
simulated verifier is **tests only**, loudly labelled and refused in production.
Google Confidential Space token verification is implemented; real TDX/cloud
acceptance remains a deployment test. Unsupported AMD SNP/GPU paths fail
closed. See [delegation protocol and remaining hardware tests](docs/DELEGATION.md).

## Observation and disclosure

Analysts submit through a domain client, then use public per-site `trk_...`
tracking IDs with `ds.hpc.status()`, `ds.hpc.wait()`, `ds.hpc.result()` and
`ds.hpc.outputs()`. Shared state is queued/running/terminal; terminal does not
mean publication succeeded. `ds.hpc.load_output()` assigns an opaque reference
in the server session. It does not download the data.

Private images, feature rows, source paths, rosters, credentials and execution
logs stay outside the shared analyst API. A domain must reauthorize every
materialization and apply disclosure control to all client-visible results.
External execution is an approved extension of the site's processing boundary;
encryption does not authorize an otherwise prohibited transfer. See
[disclosure controls](DISCLOSURE_CONTROL.md).

Reuse requires immutable inputs and an exact runtime identity. It never grants
access to another study. Session placeholder kinds `assign_table`,
`assign_resource`, `assign_expr` and `aggregate` are rejected; domain methods
prepare inputs before submission and materialize authorized results afterward.

Version 0.5.0 migration details are in [NEWS.md](NEWS.md) and the exact dsImaging
migration checklist in [SDK.md](SDK.md). The older `hpcSubmitInternal()` list API
and v1 publisher callbacks remain for domain packages migrating separately.
