# Optional standard pipeline runners

`ds_pipeline_runner()` adapts three installed workflow formats to dsHPC's
existing typed artifact contract. Existing sites need no engine, Python
adapter, image, registration or configuration change. The new constructors are
server SDK functions, absent from the DataSHIELD method allowlist.

| Kind | Exact version checked | Execution inside the dsHPC job |
| --- | --- | --- |
| `nextflow` | Engine `-version` | Pinned local workflow, local executor, offline mode |
| `snakemake` | Engine `--version` | Pinned Snakefile, local executor, fixed cores/memory |
| `monai` | MAP application manifest `version` | Pinned MAP image/manifests, approved application argv |

## Site and domain preparation

Prepare the selected engines, Python 3, Java where needed, native libraries,
workflow modules, plugins and models in an approved image before service starts.
Pin the resulting **image digest**, engine/application version and complete
workflow bundle. No installer or registry lookup runs in the adapter. The
image digest pins the dependency closure; the version probe detects mismatched
engine launches. An installed mutable executable outside that image is not an
equivalent deployment. Do not put credentials in the image or MAP manifests.

Nextflow uses `-C` to exclude ambient configuration, `-params-file` for JSON
parameters, and `-offline`. A declared `nextflow.config` in the bundle is read
before dsHPC's final local-execution settings. `NXF_OFFLINE=true` also prevents
plugin downloads in Nextflow 24.04 and later. Preinstall each exact plugin
version and the selected `NXF_VER`; provide the image's `NXF_HOME` with its
runtime files. The example pins 24.10.4.
[Nextflow CLI](https://docs.seqera.io/nextflow/reference/cli),
[run options](https://docs.seqera.io/nextflow/reference/cli/run),
[environment variables](https://docs.seqera.io/nextflow/reference/env-vars).

Snakemake receives a private JSON `--configfile`, `--executor local`, explicit
`--cores` and `mem_mb`, and disables ambient/global workflow profiles. The
adapter does not enable Conda, Apptainer or remote executor deployment. Package
the required environments/modules beforehand; a trusted Snakefile must not
attempt remote imports. The example pins 8.29.1.
[Snakemake 8.29.1 CLI](https://snakemake.readthedocs.io/en/v8.29.1/executing/cli.html).

MONAI Application Packages are OCI images with `/etc/holoscan/app.json` and
`pkg.json`. Their application manifest describes the command and environment.
Export both manifests during image preparation and include them in the pinned
bundle. dsHPC compares their bytes with the manifests inside the selected image,
checks the application version, and executes the domain's approved argv after
matching it to the manifest command. It supplies `HOLOSCAN_INPUT_PATH`,
`HOLOSCAN_OUTPUT_PATH` and related job paths. This supports finite batch MAP
applications. Shell expressions/interpreter text and network services require a
reviewed static batch adapter: directly evaluating those commands would bypass
dsHPC's argv and data access boundary. There is no nested Docker daemon or
host socket. The optional `DSHPC_REQUEST_FILE` extension carries typed params.
[MAP specification](https://github.com/Project-MONAI/monai-deploy/blob/main/guidelines/monai-application-package.md).

Use the site's existing container backend. The default `network="none"`
rejects an enabled network or an unavailable isolation backend before launch.
Docker/Podman use the explicit entrypoint and network configuration; Kubernetes
requires the existing operator declaration of enforced NetworkPolicy;
Apptainer/Singularity use dsHPC's existing namespace guard. The image reference
must be resolvable by that runtime, preprovisioned without a runtime download.
The runner declaration sets `pull="never"`; configure Kubernetes image pulling
consistently with offline provisioning. The Python adapter and offline engine
switches **do not establish OS isolation**. An administrator must validate the
chosen backend with its real image and CNI/runtime. For an expressly approved
network operation, a domain may declare `network="site"`; site policy then
determines connectivity. No analyst argument changes this decision.

All engine child work stays within one dsHPC job allocation. CPU, memory, GPU,
timeout and cancellation continue through the existing execution unit. Engine
settings guide local scheduling; only the backend's resource controls enforce
hard limits. Review the trusted workflow for correct resource declarations and
local execution. Do not bake another scheduler's credentials into its image.

## Domain package contract

This example belongs in a trusted server package's capability preparation, not
an analyst session. `workflow_image` is its administrator-approved image digest;
the bundle comes from the installed domain package. No per-study registration
is involved.

```r
bundle <- dsHPC::ds_pipeline_bundle(
  system.file("workflows", "qc", package = "dsExample"),
  c("main.nf", "nextflow.config", "modules/qc.nf")
)
runner <- dsHPC::ds_pipeline_runner("dsExample_qc",
  kind = "nextflow",
  version = "24.10.4", image = workflow_image, bundle = bundle,
  entrypoint = "main.nf", executable = "/opt/nextflow/nextflow",
  params = list(scale = dsHPC::ds_param("number", min = 1, max = 10)),
  inputs = list(table = dsHPC::ds_input("table")),
  outputs = list(metrics = dsHPC::ds_output("metrics.json", "json", "qc_v1")),
  resources = list(memory_mb = 1024L, cpu_slots = 1L), timeout_secs = 60
)
dsHPC::register_dshpc_runner(runner)
```

`bundle$sha256` hashes sorted UTF-8 lines `SHA256 SPACE relative-file LF`.
Each source is checked before copying and each copy is checked again. The
adapter repeats the bundle and input checks inside the image. Symlinks,
hardlinked files, traversal, missing entries, wrong versions and changed image
manifests fail closed. Only explicitly listed source files enter the read-only
input mount. Domain installation/registration captures the expected hashes;
changing a workflow requires an intentional new declaration and runtime seal.

Nextflow reads `params.dshpc`; Snakemake reads `config["dshpc"]`. Both receive
`request_file`, `output_dir`, typed `params`, and input descriptors containing
path/kind/digest. MAPs receive only declared data files under input-port names
in their input directory. Their application can read typed parameters through
`DSHPC_REQUEST_FILE`. Parameters never become executable text or engine flags.
The adapter runs from private writable job scratch; MAP applications must use
the supplied input/output environment paths and absolute installed code/model
paths instead of requiring a writable image working directory. Engine scratch
is removed before output admission, including internal workflow symlinks.
Static workflows must themselves treat values as data: interpolating them into
shell scripts inside a workflow would reintroduce an injection risk.

Outputs and engine diagnostics remain private. Existing output contract checks,
resource budgets, publisher validation and disclosure gates apply. Pipeline
engines grant no publication permission. In particular, row-level tables,
images, masks, embeddings and predictions are never analyst results merely
because a workflow produced them. Standard provenance records the declaration,
image and `pipeline$bundle$sha256`; the domain controls any provenance release.

## Three runnable synthetic examples

`inst/examples/pipelines` separates one-time administrator setup from analyst
calls. Its optional `dsPipelineExamples` server package contains a tiny
Nextflow workflow, a Snakemake rule, and a synthetic MAP application/manifests.
All compute the same private metrics from three installed synthetic rows. The
MAP is a minimal fixture layout; build it into an approved image with the
provided application at `/opt/holoscan/app/app.py` and the manifests in their
standard directory. It does not claim a clinical model or packaged SDK runtime.

Install the optional server/client packages on the appropriate hosts. The
server profile runs `admin-prepare.R` with the three prepared image references,
and exposes only its `pipelineExampleDS` operation through the standard
DESCRIPTION allowlist. It takes an enum of three fixed synthetic operations;
there are no analyst-selected paths, images, runners or arguments. Normal
deployment uses the existing supervised worker and site configuration.

After login, analysts run `analyst-acceptance.R`. It uses only exported
`dsPipelineExamplesClient` and `dsHPCClient` functions over DSI to submit, wait,
and observe each operation. Private metrics are not returned; the normal
suppressed/bucketed dsHPC summary is the only result surface. The same script
works with configured Opal/Armadillo connections; the test uses strict DSLite
as a stand-in.

`tests/testthat/test-pipeline-runners.R` tests declarations, digest drift,
isolation preconditions, normal submission, all three outputs and the client
boundary. Its separate bounded worker and CLI-only Docker/engine stubs exercise
that actual analyst script. `tests/pipelines/test_pipeline_adapter.py` checks
engine CLI shapes, JSON parameter handling, immutable manifests, version drift,
input tampering, timeout and the real synthetic Python MAP application. These
are explicitly stub tests: Nextflow, Snakemake, a real MAP image, OCI isolation
and real Opal were not run here. Site acceptance must run the same analyst
script against real provisioned engines and verify isolation/resource behavior.

For dsImaging's later integration, its installed capability chooses the fixed
pipeline, authorizes/minimises source data, supplies `ds_input_file()` inputs,
and submits `ds_step_run_artifact()` through `ds_submit()`. A dsImaging publisher
validates scientific schema and membership before returning an opaque reusable
asset. The client exposes scientific choices, with no generic pipeline upload
or runner selection. Existing dsHPC pipelines can compose these runners with
typed `ds_output_ref()` ports.
