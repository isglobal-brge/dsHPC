# dsHPC 0.5.0: migration by role

* **Domain developer:** replace hand-built runner YAML and encoded submission
  lists with `ds_runner()`, typed contracts, `register_dshpc_runner()`, `ds_job()`
  and `ds_submit()`. Declare immutable inputs with `ds_input_file()`; use static
  argv/request-v1 scripts. Shell/inline interpreters and session placeholder
  steps fail closed. v2 publishers separate validation from idempotent commit.
* **Administrator:** use an operator-owned `DSHPC_CONFIG_FILE` and supervised
  worker; autostart is off. Keep SQLite/WAL on one control host and synchronize
  allowlists, removing `c`/`list` aliases. Preserve old runtimes until jobs drain.
  Protect outputs with hashes; old unsealed artifacts cannot silently be reused.
* **Node policy:** shared tracking is the default and exposes logical workflow
  existence/count/state to co-tenants. Scoped mode disables the whole shared API.
  Optional admin authority is node-wide; use a private rotating hash file and
  operator-only method profile. Per-owner accounting is not authentication.
* **Analyst:** submit with a domain client, observe logical public tracking IDs
  with dsHPCClient, and reauthorize resources before reuse. An opaque output
  assignment never downloads a table. Terminal state alone does not mean success.
* **Optional integrations:** scheduler templates, Trustee, pinned workflow engines
  and private signed provenance extend the existing runtime; they neither install
  dependencies automatically nor establish real hardware acceptance.

# dsHPC 0.5.0 (unreleased)

* Added optional external-backend scheduler templates for PBS/Torque, SGE/UGE,
  LSF, HTCondor and AWS Batch, with bounded literal-argv control commands,
  resource requests, conservative status mapping and cancellation. Administrator
  configuration examples and fake scheduler CLI tests ship with the package.
* Added a fail-closed Trustee v0.23.0 EAR verifier beside Google Confidential
  Space. It pins the AS signer/build/policy, binds per-attempt keys and nonce,
  and checks measured workload/InitData and TCB/debug policy for TDX, SNP, SGX
  and Azure confidential vTPM. Azure requires a trusted v2-only AS ingress;
  synthetic evidence is test coverage, not live hardware acceptance. See
  docs/TRUSTEE.md.
* Added optional pinned Nextflow, Snakemake and MONAI Application Package runner
  kinds. Workflow bundles, exact versions and OCI images are pinned; static
  adapters use request_v1 and argv, declared ports and network isolation by
  default. Small admin/domain fixtures and analyst-only examples are included.
* Added private per-job/publication Workflow Run RO-Crate exports and signed
  in-toto/SLSA statements, with digest verification and independent signer/builder
  pinning. Sensitive parameters are excluded by default. These server-package
  APIs do not expose provenance or patient-level outputs to analysts. See
  docs/PROVENANCE.md for the later dsImaging integration.
* All standards integrations are optional; no engine, scheduler, attestation
  service, signer or Python environment is installed or contacted automatically.

* Added exported typed runner/parameter/input/output/job/pipeline builders,
  direct-list ds_submit(), named output references, synthetic in-process test
  helpers, SDK.md and the vignette "A runner in ten minutes". These exports
  are server-package APIs, not generic DataSHIELD submission methods.
* Unsupported assign_table, assign_resource, assign_expr and aggregate steps
  now fail at submission and when encountered in old persisted jobs.
* Shell runners, interpreter text execution and command wrappers are rejected.
  New request_v1 runners receive typed parameters and staged input descriptors
  in JSON. Legacy argv_v1 accepts bounded finite primitive scalar values.
  Parameter values are no longer copied to runner environment variables or
  diagnostic logs. The built-in Parquet staging runner is a static script.
* Added v2 publisher callbacks with a required domain validator, typed opaque
  publication, stable idempotency key and no database handle. V1 callbacks
  remain supported. An unknown named publisher fails closed.
* Worker settings use typed parsing and an explicit production configuration
  file. Autostart defaults off and disabled autostart is respected at submit.
  Installation does not download runtimes or modify operator profiles.
* Backend/scheduler operations are bounded by finite timeouts. Container
  execution uses per-job read-only input and own-output mounts, network off by
  default, and restrictive Kubernetes identity/network/security policy.
* Enforced the single-host local SQLite rule. Registry schema 4 records output
  SHA-256 checksums, verified before reuse/materialization; old unhashed output
  cannot be silently reused. Admin authentication supports constant-time
  digest comparison and key rotation.
* Delegated results require authenticated job/attempt/runtime-bound content
  manifests and reject replay. Optional confidential staging uses per-job AEAD
  and pluggable attestation verification. The simulated verifier is tests-only
  and refused in production. Unsupported verifier/TEE/GPU combinations fail closed;
  real Confidential Space/cloud and hardware acceptance remain deployment tests.

## Migration from 0.4.x

* Drain old jobs before incompatible runner/runtime changes. Stop old workers,
  back up the local database and matching artifacts, then upgrade and restart
  from the same explicit typed configuration. Never share SQLite WAL state
  across hosts or a network filesystem. See docs/TOPOLOGY.md and DEPLOYMENT.md.
* Replace shell/-c/-e runner definitions with installed static scripts or
  modules. Migrate parameters to ds_param() and request_v1; remove dependence
  on DSHPC_CFG_*, arbitrary inherited environment and command/env logging.
  Only allowlisted non-secret runtime knobs may be set through runner env.
* Existing decoded-list hpcSubmitInternal(), config= argument and v1 publishers
  remain available. Existing private/global visibility and logical tracking
  IDs keep their meanings. ds_submit() can infer the caller's domain label.
* Replace placeholder session operations with real domain preparation before
  submission and authorized domain materialization after completion. Exporting
  an R SDK helper never makes it an approved remote DataSHIELD method.
* dsImaging can migrate separately from its current API; SDK.md gives exact
  registration, builder, input/parameter and publisher changes. Content and
  cohort authorization remain domain responsibilities; reuse is not access.

# dsHPC 0.4.0

* Compiled DAG jobs dispatch independent artifact nodes concurrently, with
  `dshpc.max_parallel_steps = 2` by default and `1` for sequential execution.
  Explicit dependencies control staging and readiness; plain `steps` jobs keep
  their sequential behavior.
* SQLite schema version 3 records per-step PIDs, launch identities, retries and
  resource allocations. Recovery adopts surviving runners and retries only
  interrupted nodes; permanent failures drain running branches before the job
  becomes terminal. DAG progress counts completed nodes. Existing databases
  migrate without changing capabilities, sealed specs or shared tracking.
* DAG resource admission and cache waits preserve each sibling's reservation.
  Local, container and accepted external steps can overlap within one job.
* Apptainer/Singularity default to `--containall --net --network none` and verify
  isolation before executing runner code. Unsupported or ignored isolation
  fails closed. Embedded containers now use the same builder as delegated ones.
* Shared tracking remains the existing coarse root protocol; step counts,
  timings, fan-out and intermediate errors remain private. No client change is
  required. Release validation is recorded under `inst/validation/v0.4.0/`.

# dsHPC 0.3.0

* Added a durable shared-knowledge catalogue with one neutral `trk_` root per
  logical workflow. The paginated analyst queue exposes only coarse state and
  a closed neutral `analysis` / `imaging` category; it never enumerates
  collection children, retries, raw labels, counts, progress, timestamps,
  errors, or scheduler topology.
* Added capability-free shared status and disclosure-controlled result lookup.
  A tracking id addresses only shared knowledge: private job reads and all
  control operations retain their existing capability or administrator gates.
* Added explicit `internal_only`, `server_reusable`, and `client_safe` output
  classification. Reusable outputs can be assigned as path-free opaque server
  references and resolved by trusted domain packages without sending values to
  the client; every later client result remains subject to domain disclosure
  control.
* Global direct submissions with a trusted immutable identity attach to the
  same active or completed canonical execution. Whole-job and step reuse require
  a trusted lowercase SHA-256
  `reuse_fingerprint` binding immutable external inputs and an operator-set
  `runtime_revision` binding the exact executable/container/model bundle;
  reuse is disabled when the runtime revision is absent or changes.
  Explicit primary submissions require it as well. Explicit workflow roots
  support idempotent primary execution, hidden fan-out children, retry after
  failure, opaque domain references, and a terminal seal.
* Added `dshpc.queue_visibility = "shared" | "scoped"`. Shared is the normal
  node policy; scoped disables the entire tracking/result/reuse analyst surface
  while preserving capability-based compatibility APIs and the previous
  copy-on-dedup behaviour for completed global jobs.
* Extended garbage collection so unreferenced collection children can expire
  without deleting published root knowledge, and stale unattached root
  reservations expire after retention. Existing global jobs are not
  automatically backfilled, avoiding historical execution cardinality leaks.
* Whole-job identity now includes dsHPC, provider/publisher versions and runner
  definitions. Reuse is disabled for explicit cache opt-outs and effectful
  session operations. Tracking publication and garbage collection are
  serialized, publication is idempotent, and primary/collection execution modes
  cannot be mixed on a root.
* Schema migration is now versioned and serialized under SQLite's writer lock;
  ordinary Studio/status reads no longer rerun migration writes.
* Shared output metadata now uses fixed ordinal aliases and a closed shape: at
  most one opaque `server_object` and one count-only `summary`. Internal output
  names and output multiplicity no longer enter Studio or client responses.

# dsHPC 0.2.5

* Added backend-neutral DataSHIELD Resource selection for administrator-managed
  Slurm, external, and Kubernetes execution units. New jobs persist a sealed,
  credential-free unit snapshot; the local/site default is sealed as well.
* Added Resource contracts for both Opal and Armadillo. Armadillo transport JWTs
  are accepted only as transient platform metadata and are discarded before
  the Resource client or durable job retains the selector.
* Unit changes and revocation are checked before every new submission or step,
  while old snapshots remain usable for status and cancellation of work already
  launched. Command integrity is now independent of current file availability.
* Added explicit physical resource pools for unit aliases and included unit
  identity in scheduler and step-cache isolation.
* Durable unit snapshots reject generic Slurm/container extra arguments, which
  could otherwise persist credentials or privileged flags. Such configuration
  belongs in admin-controlled wrappers or runner definitions.
* Added a trusted, exact-label `hpcStatusInternal()` API for domain packages;
  it is not registered as an analyst-callable DataSHIELD method.
* Delegated scripts, runner admission, failure accounting, and scheduler
  budgets now consistently use the unit settings sealed into each job. Legacy
  and current site-default jobs also share one scheduler pool after upgrade.
* Selected units are revalidated against each domain label, and revocation is
  covered across queued and continuing jobs while completed status remains
  readable.
* Added `dshpc.site_default_pool_id` so a selectable alias of the physical
  default executor can share the same scheduler budget without double-counting
  capacity.
* Unit initialization now accepts only a platform-resolved Resource client;
  an in-session raw descriptor cannot bypass Opal or Armadillo Resource
  authorization.
* Workers now terminalize unreadable durable job specifications and invalid
  execution-unit snapshots instead of leaving jobs permanently pending or
  running. The transition is transactional, releases stale scheduler leases,
  and records a detail-free audit event; transient database failures remain
  retryable.

# dsHPC 0.2.4

* Queue admission now checks per-owner and global quotas inside the same
  immediate SQLite transaction that creates the job, preventing concurrent
  submissions from exceeding configured limits.
* Artifact retries remove and verify the exact failed attempt directory before
  resetting durable state, so stale outputs and scheduler markers cannot be
  mistaken for a new attempt.
* Remote cancellation and timeout are now two-phase operations. Jobs retain
  their lease and remain running until Slurm, Kubernetes, or an external
  wrapper confirms a terminal state; rejected cancellation never creates a
  duplicate retry.
* Slurm and external wrapper responses have strict, stderr-separated contracts;
  backend identifiers are bounded ASCII values, cancelled Slurm jobs cannot be
  interpreted as successful, and the default step timeout is enforced locally
  and translated to a Slurm time limit.
* Shared-cell leader liveness uses the persisted heartbeat for another node
  instead of testing a process id from the wrong PID namespace.
* Generated artifact scripts use portable POSIX `sh`, including minimal Alpine
  executor images. The Docker HPC-unit and complete package checks cover the
  resulting submit, poll, output, retry, cancellation, and recovery paths.

# dsHPC 0.2.3

* Retired generic DataSHIELD submission, loading, enumeration, studio, and
  scheduler methods. Persisted entries for those dsHPC functions now fail
  closed; trusted domain packages use non-registered `*Internal` functions
  instead. Upgrades must also remove the historical `c=base::c` and
  `list=base::list` aggregate aliases from the effective server allowlist,
  because direct base-R aliases cannot be retired by dsHPC code.
* Added per-job capabilities containing 244 random bits; only their SHA-256
  digests are stored. Analyst status, result, output, and log calls reject raw
  job identifiers and expose only capability-authorized, disclosure-controlled
  data. Persisted pre-0.2.3 jobs lack a capability hash and therefore fail
  closed after upgrade; operators must drain them before upgrading or resubmit
  them afterwards. Job-symbol resolution no longer consults the process-global
  workspace, preventing a private handle there from crossing DataSHIELD
  sessions in a shared R process.
* Added the explicit `hpcJobReferenceDS()` endpoint for exporting a portable
  bearer. Routine status and result payloads no longer contain that credential,
  and result-reconstruction failures are mapped to a path-free public error.
* Reduced public status to coarse state/completion, removed runner logs and
  exact operational progress, and rebuilt results exclusively from outputs
  explicitly marked client-safe with an allowed kind. Marked-safe values now
  also pass the same configured cardinality floor used by internal loading;
  arbitrary list summaries fail closed, while the built-in count-only summary
  has a closed schema.
* Runner parameters now fail closed when `allowed_params` is absent. Managed
  runner and publisher registrations default to no overwrite, record their
  registering package, reject cross-package replacement, and enforce that
  package against the job label. Installed dsHPC runners take precedence over
  writable registry files, preventing built-in name shadowing. Deployments
  using dsImaging's directly written `image_preprocess` definition must rename
  that domain runner (and its workflow references) because dsHPC already ships
  a built-in with that name.
* **Runner migration:** artifact subprocesses no longer inherit the Rock,
  worker, or scheduler environment. They receive a minimal explicit
  environment with per-step `HOME`/temporary directories; Slurm uses
  `--export=NONE`. Runner definitions that relied on inherited variables must
  declare the required non-reserved values in their YAML `env` mapping.
* Disabled private cross-job cache/deduplication, enforced output cardinality
  before internal assignment, parsed CSV records rather than counting physical
  lines, rejected non-tabular references with unknown cardinality, and
  suppressed all counts below the configured DataSHIELD subset threshold,
  including zero.
* Added a runtime boundary for DataSHIELD evaluators that validate only the
  outer call: public methods accept literal/symbol arguments without evaluating
  nested calls, while server-only APIs require a matching domain package
  namespace in the call stack.
* Confined output references to their exact job artifact tree, rejected
  symbolic links throughout runner outputs, cache inputs, deduplicated jobs,
  and publisher inputs, and copied reused outputs into a job-owned tree.
* Workers now recover interrupted whole-job clones after restart, rebuilding
  their independently owned output trees from an exact-label, exact-spec
  completed source and failing closed when no valid source remains.
* Hardened upgrades of existing storage: package load performs a symlink-safe,
  once-per-version permission pass (`0770` directories, `0660` files), and the
  supplied systemd unit now creates worker logs under `UMask=0007`.
* Removed dsHPC's cross-package call to `dsImaging` generation cleanup. Imaging
  generation expiry must account for domain lifecycle state and no longer runs
  from the generic job garbage collector.
* Preserved artifact sizes above 2 GiB as validated SQLite integers/R doubles
  (exact through 2^53) while continuing to suppress sizes from public payloads.
* Resource leases remain conservatively scoped to the maximum requirement of
  any step for the whole job. Sites must configure finite quotas and domain
  packages must provide a stable authorized owner; per-step leasing and a
  runtime-authenticated analyst identity remain deployment/policy concerns.

# dsHPC 0.2.2

* Corrected the `hpcLoadOutputDS` documentation to describe its actual
  semantics: it is a guarded DataSHIELD `AssignMethods` entry. Domain
  server-side packages are the primary intended callers; deployments may
  allowlist it for direct analyst use, with the same guards in either case
  (mandatory `required_label` ownership check, terminal FINISHED/PUBLISHED
  state check, `nfilter.subset` disclosure floor on tabular outputs). The
  previous roxygen block contained two merged doc blocks with a stale
  "not directly callable by users" claim and duplicated parameter entries.
* Added contract-test coverage for slurm submission flags
  `--partition`/`--account`/`--qos` (options `dshpc.slurm_partition`/
  `dshpc.slurm_account`/`dshpc.slurm_qos`) and for slurm status reaping
  when `sacct` is missing: after an empty `squeue` probe, state is taken
  from the step directory's local `exit_code` file, or reported as
  unknown/still running when that file is absent.
* No code behavior changes.
