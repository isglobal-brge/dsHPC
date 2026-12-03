# dsHPC 0.5.0 — for server-package developers

dsHPC supplies typed jobs, durable execution, verified publication and safe
workflow observation for DataSHIELD domain packages. Your package authorizes
inputs and scientific operations, validates output membership and controls every
aggregate. Analysts submit through your domain client.

## A minimal runner and test

An installed Python script reads a private request and writes declared files.
The complete [metrics runner](inst/examples/sdk/metrics.py) uses only Python's
standard library. Declare its contract in your server package:

```r
runner <- dsHPC::ds_runner(
  "dsExample_metrics",
  command = "/usr/bin/python3",
  args = c(
    system.file("runners", "metrics.py", package = "dsExample"),
    "--request", "{request_file}",
    "--output", "{output_dir}"
  ),
  params = list(scale = dsHPC::ds_param("number", min = 0, max = 10)),
  inputs = list(table = dsHPC::ds_input("table")),
  outputs = list(metrics = dsHPC::ds_output("metrics.json", "json", "metrics_v1")),
  timeout_secs = 30
)
```

`ds_param()`, `ds_input()` and `ds_output()` declare finite parameters, staged
input roles and required confined outputs. They do not authorize a file or make
an output client-safe. Test the contract with a distinct synthetic fixture:

```r
fixture <- tempfile(fileext = ".csv")
write.csv(data.frame(value = c(1, 2, 3)), fixture, row.names = FALSE)
result <- dsHPC::ds_test_runner(
  runner,
  params = list(scale = 2),
  artifacts = list(table = dsHPC::ds_input_file(fixture, "table")),
  execute = function(request, output_dir) {
    values <- read.csv(request$inputs$table$path)$value
    jsonlite::write_json(
      list(total = sum(values) * request$params$scale),
      file.path(output_dir, "metrics.json"),
      auto_unbox = TRUE
    )
  }
)
stopifnot(nchar(result$metrics$sha256) == 64L)
unlink(fixture)
```

The test executes an R stand-in and checks staging/contracts/hashes; run the
installed Python script under a supervised worker to test subprocess isolation.
Inside your installed package, register once and submit after authorizing and
minimizing the input. `authorized_csv` and `owner_env` are private domain inputs:

```r
dsHPC::register_dshpc_runner(runner)
job <- dsHPC::ds_job(
  label = "dsExample",
  visibility = "global",
  steps = list(
    dsHPC::ds_step_run_artifact(
      "dsExample_metrics",
      params = list(scale = 2),
      artifacts = list(table = dsHPC::ds_input_file(authorized_csv, "table"))
    )
  )
)
handle <- dsHPC::ds_submit(job, session_env = owner_env)
```

These exports are trusted server-package APIs, absent from the DataSHIELD method
allowlist. Registration/submission checks the installed caller. Pass public
tracking IDs through your client; keep private capabilities and artifacts local.
Add a v2 publisher with a separate scientific validator and idempotent commit
before exposing reusable output. See the [SDK guide](SDK.md) and
[runner article](vignettes/articles/runner-in-ten-minutes.Rmd).

## Deploy and extend

A production worker reads an operator-owned `DSHPC_CONFIG_FILE` and runs under
supervision. Autostart defaults to false. SQLite/WAL state belongs to one control
host; never share its database over a network filesystem. Separate incompatible
trust domains with separate stores and OS identities. See
[deployment](docs/DEPLOYMENT.md), [topology](docs/TOPOLOGY.md) and the
[worker configuration](inst/config/worker.yml).

| Integration | Implemented contract |
| --- | --- |
| [Schedulers](inst/schedulers/README.md) | PBS/Torque, SGE/UGE, LSF, HTCondor and AWS Batch templates; bounded argv commands and conservative terminal-state parsing |
| [Pipelines](docs/PIPELINE_RUNNERS.md) | `ds_pipeline_bundle()` and `ds_pipeline_runner()` for pinned Nextflow, Snakemake and MONAI Application Packages; typed ports and exact engine/image identities |
| [Trustee](docs/TRUSTEE.md) | Pinned v0.23.0 EAR-04 verification, AS signer/policy/InitData binding and explicit TCB/debug checks |
| [Provenance](docs/PROVENANCE.md) | Private Workflow Run RO-Crate, in-toto/SLSA statements and Ed25519 DSSE signatures; independent signer/builder pins |

No engine, scheduler, model or attestation service is installed automatically.
Standard provenance remains private and does not confer a SLSA assurance level.
A scheduler's successful exit does not authorize scientific publication.

## Delegation and confidential computing

Trusted delegation authenticates completion against job, step, attempt and
runtime, rejecting tampering and replay before output registration. A supervisor
signature establishes origin; it does not establish hardware confidentiality.

Confidential mode encrypts staged inputs with per-job keys and uses a site-owned
attestation broker. Google Confidential Space token verification and Trustee
verification are implemented. Trustee has policy adapters for TDX, SNP, SGX and
Azure confidential vTPM; these require actual matching hardware evidence and site
acceptance. Direct unsupported SNP/GPU verifier paths fail closed. Simulated
attestation is tests-only and refused in production. No live hardware acceptance
or protected GPU path is established by the package tests. See
[delegation](docs/DELEGATION.md) and [Trustee limits](docs/TRUSTEE.md).

Runners use argv without shell/inline interpreter code. Containers receive narrow
mounts and default to no network; an unproved isolation request fails closed.
Attestation does not authorize a prohibited transfer or release patient data.

## Observation and node policies

`dshpc.queue_visibility = "shared"` exposes logical roots, coarse state and neutral
kind to other analysts on the node. Paging reveals the exact number of roots.
`"scoped"` disables that complete shared API. Reusable objects stay server-side
and consumers must reauthorize them. Generic client summaries allow only gated,
bucketed counts. Remote administration is disabled without an admin key; enabling
it creates a node-wide bearer secret. Prefer an operator-only profile and the
private rotating hash file described in [disclosure control](DISCLOSURE_CONTROL.md).
[dsHPCClient](https://github.com/isglobal-brge/dsHPCClient) provides observation;
[NEWS](NEWS.md) contains migration instructions.

Build this documentation locally from the checkout with
`Rscript tools/build-docs.R` after installing pkgdown, knitr and rmarkdown.
The build uses precomputed articles and does not deploy.
