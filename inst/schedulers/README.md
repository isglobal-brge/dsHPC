# Optional scheduler templates (administrator guide)

These adapters select dsHPC's existing `external` backend. Install only the
adapter for a scheduler your site already operates; embedded, Slurm and
Kubernetes deployments need no additional software or configuration. The
adapter uses Python 3.9+ standard-library modules on the controller. Compute
nodes or the approved cloud image must provide `/bin/sh` and GNU
`/usr/bin/timeout`. The native scheduler commands remain administrator programs,
never analyst-supplied argv.

The templates retain dsHPC's resource admission, delegation policy, signed
supervisor receipts, cancellation reconciliation, publication and disclosure
checks. A scheduler reporting completion does not authorize publication. The
trusted or confidential supervisor must still execute the sealed/admitted
request and provide the receipt expected by dsHPC. No patient data, runner
parameters, input filenames or output contents enter scheduler names; the job
name is an opaque hash. Scheduler diagnostics are redacted from responses and
runner streams are discarded by the existing execution script.

## Configure a worker

Copy one installed JSON template into an administrator-owned configuration
directory, edit it and protect it from group/world writes. The adapter rejects
symlinks, unknown fields, duplicate JSON keys, oversized files and mismatched
scheduler kinds. Do not edit the installed package template in place. Keep the
JSON and its parent directory under administrator control, and include its
digest, adapter version and scheduler configuration in your existing immutable
`runtime_revision` deployment seal. Drain running jobs before changing these
files: recovery uses the same configured endpoint and command paths.

This is an **administrator setup script**, not an analyst example:

```r
library(dsHPC)
file.copy(system.file("schedulers", "pbs.json", package = "dsHPC"),
          "/etc/dshpc/pbs.json", overwrite = FALSE)
Sys.chmod("/etc/dshpc/pbs.json", "0600")
# Edit absolute executable paths and optional queue/project in pbs.json.
worker <- yaml::read_yaml("/etc/dshpc/worker.yml")
worker <- modifyList(worker, hpcSchedulerTemplate("pbs", "/etc/dshpc/pbs.json"))
yaml::write_yaml(worker, "/etc/dshpc/worker.yml")
Sys.chmod("/etc/dshpc/worker.yml", "0600")
```

`hpcSchedulerTemplate()` returns `executor_backend`, `external_submit_cmd`,
`external_status_cmd` and `external_cancel_cmd`. It does not submit anything or
change session options. The command fields are argv arrays including the
interpreter, adapter, scheduler kind, configuration path and action. Workers
use their existing explicit `DSHPC_CONFIG_FILE` and `delegation_policy_file`.
The scheduler kind is one of `pbs`, `torque`, `sge`, `lsf`, `htcondor`,
`aws_batch`. The supplied cloud JSON deliberately requires replacement values
and confirmation of the deployment's network isolation before it can run.

Common JSON fields are `schema_version: 1`, `scheduler`, a `commands` mapping of
CLI names to executable paths, optional `queue`/`project` where supported, and
optional `environment`. Command values contain one executable, not shell text;
a site-specific executable wrapper can supply scheduler-specific transport.
Use absolute paths in production. `environment` is an explicit mapping for
site client settings such as `SGE_ROOT`, `SGE_CELL` or `LSF_ENVDIR`; it cannot
override `DSHPC_*`. Ambient session credentials are excluded. Protect credential
files separately and expose their paths only to the control client.

All templates use shared storage: the worker writes `run_step.sh` and a private
`scheduler-run.sh` in the local step directory, then submits their mapped compute
paths. Configure existing `backend_path_mappings` if the controller and compute
nodes mount that storage at different paths. The original signed supervisor
flow is unchanged. The scheduler identity must read the scripts through the
same protected job group; only the declared output directory is writable by
the artifact runner. The templates do not create an alternate data transfer or
credential distribution channel.

## Resources and native commands

The adapters receive positive CPU slots, total memory in MB, the requested GPU
count from dsHPC's existing required/optional GPU policy, and the minimum of the
runner timeout and `default_timeout_secs`, including fractional runner durations.
They request one node for each
artifact step. Unsupported or misconfigured resource requests fail submission.

| Template | Submission and resource translation | Status and cancellation |
|---|---|---|
| PBS Professional / OpenPBS (`pbs`) | `qsub`, `select=1:ncpus=N:mem=Mmb[:ngpus=G]`, `walltime=HH:MM:SS`; optional `-q`/`-A`. | `qstat -f -x ID` includes history; `qdel ID`. Retain completed job history. [PBS User Guide](https://help.altair.com/2024.1.0/PBS%20Professional/PBSUserGuide2024.1.pdf) |
| Torque (`torque`) | `qsub`, `nodes=1:ppn=N[:gpus=G]`, `mem=Mmb`, `walltime`; optional `-q`/`-A`. | `qstat -f ID` reads retained completed jobs; `qdel ID`. Enable a retention interval covering worker recovery. [Torque qsub](https://docs.adaptivecomputing.com/torque/6-1-0/adminGuide/Content/topics/torque/commands/qsub.htm), [qstat](https://docs.adaptivecomputing.com/torque/6-1-0/adminGuide/Content/topics/torque/commands/qstat.htm), [GPU resource syntax](https://docs.adaptivecomputing.com/torque/6-1-0/adminGuide/Content/topics/moabWorkloadManager/topics/resourceManagers/rmextensions.html) |
| SGE / compatible UGE (`sge`) | `qsub -terse`, `-pe PE N`, `h_rt`, per-slot `h_vmem=ceil(M/N)M`. `memory_resource` adds a per-slot consumable, e.g. site-configured `mem_free`; GPU resource is explicit. | `qstat -xml -s prsh`, then `qacct -j ID` when absent; `qdel ID`. Configure readable accounting and a single-host PE. [qsub](https://gridscheduler.sourceforge.net/htmlman/htmlman1/qsub.html), [qstat](https://gridscheduler.sourceforge.net/htmlman/htmlman1/qstat.html), [qacct](https://gridscheduler.sourceforge.net/htmlman/htmlman1/qacct.html), [memory limits](https://gridscheduler.sourceforge.net/htmlman/htmlman5/queue_conf.html) |
| LSF (`lsf`) | `bsub -n N -M MMB -R 'span[hosts=1] rusage[mem=MMB/job]' -W ceil(seconds/60)`; `-gpu num=G:mode=exclusive_process`; `-env none`. | `bjobs -a -noheader -o "jobid stat exit_code delimiter='\|'" ID`; `bkill ID`. Requires LSF 10.1 FP9+ per-job reservation syntax and job-wide memory enforcement configured by the site. [resource reservation](https://www.ibm.com/docs/en/spectrum-lsf/10.1.0?topic=9-resource-management), [explicit units](https://www.ibm.com/docs/en/spectrum-lsf/10.1.0?topic=requirements-resource-requirement-strings), [formatted status](https://www.ibm.com/docs/en/spectrum-lsf/10.1.0?topic=information-customize-job-output), [environment](https://www.ibm.com/docs/en/spectrum-lsf/10.1.0?topic=o-env) |
| HTCondor (`htcondor`) | Private submit file; `condor_submit -terse`; `request_cpus`, `request_memory`, `request_gpus`, `periodic_remove`; `getenv=false`, `should_transfer_files=NO`, one vanilla job. | `condor_q ID -json`, then `condor_history ID -json -match 1` when absent; `condor_rm ID`. [submission](https://htcondor.readthedocs.io/en/latest/users-manual/submitting-a-job.html), [submit CLI](https://htcondor.readthedocs.io/en/latest/man-pages/condor_submit.html), [queue CLI](https://htcondor.readthedocs.io/en/latest/man-pages/condor_q.html), [history](https://htcondor.readthedocs.io/en/latest/man-pages/condor_history.html) |
| AWS Batch (`aws_batch`) | `aws batch submit-job` with JSON `containerOverrides.resourceRequirements` for VCPU/MEMORY/GPU, one attempt, a revisioned definition and runtime timeout. | `describe-jobs --jobs ID`; `terminate-job --job-id ID` covers queued and running jobs. [submission](https://docs.aws.amazon.com/cli/latest/reference/batch/submit-job.html), [termination](https://docs.aws.amazon.com/cli/latest/reference/batch/terminate-job.html) |

For Grid Engine, replace the example `smp`, `mem_free` and `gpu` names with
prepared site resources. `h_vmem` is always requested; the additional memory
consumable must reserve memory per slot. `gpu_per_slot=false` means the site's
GPU complex is consumed once per job; set `true` for a per-slot complex, which
rounds up `G/N`. Missing GPU configuration fails GPU submissions; it never
silently drops a GPU request. CPU-only submissions need no GPU complex. Validate
the XML/accounting layout against the installed UGE release before deployment;
the tests exercise the common Grid Engine CLI contract, not vendor binaries.

## Bounds, states and cancellation

`backend_command_timeout_secs` (default 10) and `backend_max_output_bytes`
(default 65536) bound the entire adapter invocation and the combined output of
its child control commands. Accounting fallback and AWS definition inspection
share the same deadline/output allowance. The controller also enforces its
outer bound and kills the process tree. A nonzero control exit, exceeded bound,
unknown state, wrong ID, malformed reply or missing history leaves status
unknown and never means success or cancellation. Raw stderr is not published.

The fixed `scheduler-run.sh` argv invokes GNU `timeout` with the effective
seconds and `--kill-after=5`, then `/bin/sh run_step.sh`. It preserves literal
paths, works through path mappings and adds no analyst shell text. This provides
a seconds-based execution bound even when the native scheduler timeout rounds
up; the worker's existing timeout/cancellation reconciliation still applies.
GNU timeout sends TERM at its deadline, KILL after the grace interval and normally
returns 124 for expiry. [GNU timeout](https://www.gnu.org/software/coreutils/manual/html_node/timeout-invocation.html)
LSF's native `-W` is minute-based and AWS Batch has a 60-second minimum; those
secondary limits round up without weakening the wrapper's bound; PBS/SGE native
whole seconds also round up for fractional runner durations. [LSF limits](https://www.ibm.com/docs/en/spectrum-lsf/10.1.0?topic=started-quick-reference), [AWS timeouts](https://docs.aws.amazon.com/batch/latest/userguide/job_timeouts.html)

Implemented normalized states are:

| Source | Pending / running | Terminal evidence |
|---|---|---|
| PBS/Torque | Q/H/W/T; R/E/S/B | Exactly one matching F/C record with an explicit exit status; zero succeeds. |
| Grid Engine | qw/hqw and rerun pending; r/t/s and suspended variants | One matching `qacct` record; `failed=0` and `exit_status=0` succeed. |
| LSF | PEND/PSUSP/WAIT; RUN/USUSP/SSUSP | DONE with 0 or `-`; EXIT fails. UNKWN/ZOMBI stay unknown. |
| HTCondor | 1/5 pending; 2/6/7 and live 3 running | Completed 4 requires an exit/signal result. State 3 confirms cancellation only in history. Live 3 means removal is still in progress. [JobStatus](https://htcondor.readthedocs.io/en/latest/classad-attributes/job-classad-attributes.html#JobStatus) |
| AWS Batch | SUBMITTED/PENDING/RUNNABLE; STARTING/RUNNING | SUCCEEDED requires exitCode 0; FAILED fails. The adapter's own cancellation reason maps terminal FAILED to CANCELLED. [AWS states](https://docs.aws.amazon.com/batch/latest/userguide/job_states.html) |

Cancellation commands returning zero mean **request accepted**. dsHPC retains
the job and resource leases until a terminal status confirms it stopped. A
disappeared queue entry without retained accounting remains unconfirmed; repair
accounting access/retention instead of synthesizing a success record. Keep the
existing worker running to reconcile cancellations after controller restarts.

## AWS Batch deployment

The supplied example targets a single-node ECS/EC2 Batch job definition. Before
using it, prepare the queue, compute environment, scoped control identity,
storage and approved supervisor image. The adapter does not create cloud
resources. Configure `region`, `queue`, `job_definition` including its numeric
revision, and the expected `image_digest`. Before every submit it reads that
definition, checks the identity/revision, ACTIVE container type, exact image
digest and absence of privileged mode. It refuses to inherit a definition's
GPU request for a CPU-only job. Keep the image entrypoint compatible with the
supplied `/bin/sh scheduler-run.sh` command and include GNU timeout.

Mount the encrypted job transport storage at the configured backend paths; for
example, Batch supports EFS volumes referenced by a job definition. The trusted
supervisor must confine the artifact runner to its admitted per-job paths; do
not expose an entire controller filesystem, signing keys or cloud credentials
to the workload. [AWS EFS integration](https://docs.aws.amazon.com/batch/latest/userguide/efs-volumes.html)

Prove workload network denial in the prepared compute environment/supervisor
before setting `network_isolation_confirmed=true`. This is an operator assertion,
not an AWS network-policy installation or remote attestation check. Storage and
attestation transport belong to the supervisor; the untrusted runner still has
no network by default. Existing dsHPC delegation settings select the trusted or
confidential evidence policy. The template supplies scheduling only.

Grant the AWS CLI identity the applicable Batch definition inspection, submit,
describe and terminate permissions for approved queue/definition access, with
role permissions determined by the site's existing AWS deployment.
Supply a named `profile` and explicit `AWS_CONFIG_FILE` /
`AWS_SHARED_CREDENTIALS_FILE` paths through `environment` as appropriate to your
credential provider; keep credentials out of JSON argv, runner images and
analyst sessions. [AWS CLI configuration](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html)

## Repeatable acceptance checks

From a source checkout, `python3 -m unittest discover -s tests/schedulers -v`
runs bounded synthetic CLI fixtures for all templates. The suite validates
submit argv, resource units, mapped paths, private submit files, queue and
accounting output formats, terminal/error states, cancellation acknowledgement,
control timeout/output bounds, malformed IDs/configs, literal paths, exact
wrapper expiry and AWS definition/image pinning. R tests exercise the installed
adapter through `hpcSchedulerTemplate()` and the ordinary external backend.
The fixtures require no scheduler installation, cloud account or network.

These are administrator compatibility checks, not analyst demos. Before using
a live site, run the same submit/status/cancel sequence with an approved tiny
runner and confirm its signed receipt, requested allocation, elapsed deadline,
termination, output confinement and network denial. Synthetic tests validate
CLI contracts; they cannot validate a site's queue policy, GPU complex,
accounting retention, IAM, compute image or network configuration.
