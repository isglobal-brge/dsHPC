\name{dshpc-options}
\alias{dshpc-options}
\title{Typed dsHPC Operator Configuration}
\description{
dsHPC production controllers and workers load an explicit typed YAML/JSON file
selected by DSHPC_CONFIG_FILE. The file requires schema_version: 1 and mode:
production. Unknown fields and invalid booleans, finite limits or durations
fail closed. File values are authoritative; session options and inherited
environment values do not override or fill omitted production settings.

Without a file, development controllers accept dshpc.\ifelse{latex}{\out{\textless{}}}{<}name\ifelse{latex}{\out{\textgreater{}}}{>},
default.dshpc.\ifelse{latex}{\out{\textless{}}}{<}name\ifelse{latex}{\out{\textgreater{}}}{>}, or the corresponding DSHPC_\ifelse{latex}{\out{\textless{}}}{<}NAME\ifelse{latex}{\out{\textgreater{}}}{>} environment variable.
A separate worker always requires its explicit configuration file. Loading or
submitting does not start a worker when worker_autostart is FALSE (the default).

Important fields are home (one host's local SQLite state), runtime_revision
(an immutable SHA-256 runtime/model seal), executor_backend (embedded, slurm,
external or kubernetes), queue_visibility (shared or scoped), units_file and
runner_registry_paths (administrator-controlled catalogues).

Default finite limits include max_jobs_global=32, max_jobs_per_user=16,
max_queued_jobs_global=256, max_parallel_steps=2, default_timeout_secs=86400,
backend_command_timeout_secs=10 and max_artifact_files=4096. Non-positive or
infinite timeouts are rejected. Domain packages must provide stable authorized
ownership for meaningful per-owner quotas.

Production workers require a configured immutable runtime revision. Runner,
unit and output content identities are checked before reuse. SQLite WAL state
must not be shared across hosts or network filesystems. Container input mounts
are read-only and per-job; only the job's output is writable. Network defaults
to none. Kubernetes disables service-account token mounting and uses explicit
network and security policy. External results require an authenticated manifest.

See the source docs/DEPLOYMENT.md, docs/TOPOLOGY.md, docs/DELEGATION.md and the
inst/config/worker.yml example for configuration and migration. These settings
are operator policy, not analyst job parameters.
}
\seealso{\code{\link{hpcCapabilitiesDS}}, \code{\link{hpcSchedulerStatusInternal}}}
