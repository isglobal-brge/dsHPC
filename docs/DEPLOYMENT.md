# dsHPC 0.5.0 operator deployment

Use one controller host per SQLite state directory, on a local filesystem. R
sessions and one supervised worker on that same host may share a trust-domain
catalogue. Never mount that database into a remote worker or share it between
Rock hosts over NFS/SMB. Remote backends receive admitted job artifacts only. For
multiple control hosts, put a single control service in front of this catalogue;
a multi-host SQLite service is not supported. Separate incompatible studies into
separate OS identities, state directories, keys and runner registries.

Installation has no provisioning side effects: `configure` does not install
packages, recursively change ownership, or create services. Provision the local
home and install dependencies with your deployment tools. Run the API and worker
as a dedicated non-root user (or a shared group within the same trust domain).

Copy `inst/config/worker.yml` to an administrator-owned location such as
`/etc/dshpc/worker.yml`, set its home and immutable runtime revision, and make it
readable by the API/worker but not group/world writable. Both processes must set
`DSHPC_CONFIG_FILE` to that file. It is an authoritative, typed flat YAML mapping
with `schema_version: 1`; unknown keys, ambiguous booleans, non-finite numbers,
fractional integer limits and invalid enum values fail closed. Values from
session `dshpc.*` options and environment variables are ignored when the file is
selected. Without a file, typed options/environment are supported for in-process
developer tests; starting a separate worker still requires the operator file.

Start the supervised worker with:

```sh
Rscript /path/to/installed/dsHPC/worker/main.R /etc/dshpc/worker.yml
```

The sample systemd unit and Docker entrypoint use this command. Autostart defaults
to `false`. Neither package loading nor submission starts a disabled worker. A
local administrator may explicitly call `dsHPC:::.dshpc_worker_start()` with the
same configuration. A supervised worker reports its configuration SHA-256 in
health and the worker catalogue; an API with a different identity refuses new
artifact work. The runtime contract seals this identity for queued work too.
Changing the file requires draining/restarting the worker and resubmitting
incompatible queued jobs. Do not copy a live SQLite home to another host; stop
all writers and follow the state-owner transfer instructions for an intentional
migration. On hosts without machine-id, the fallback host token changes after a
reboot and likewise requires an offline owner-marker update.

Finite defaults are 32 running jobs, 16 admitted jobs per owner, 256 queued/running
jobs globally, 50 steps/job, 256 MiB input/output per artifact step, 4096 directory
entries per artifact tree, and a 64 MiB free-space admission watermark. Set these
for your workload; no infinite quota is accepted. Scheduler control subprocesses
have a separate ten-second wall-time limit and a 64 KiB combined-output limit;
timeout leaves status unknown, retains leases and never confirms cancellation.
Image pulls/inspections have a 120-second default bound. A watermark blocks new
work instead of deleting retained outputs; operators must configure volume limits
and retention, monitor capacity and remove expired, unreferenced artifacts.
Application output limits are checked before registration and input limits before
runner execution; enforce backend filesystem quotas for hard disk containment
while a running program writes. A malicious trusted local process can otherwise
fill the host volume before the next check.

Docker/Podman runners receive only admitted per-job input/request directories
read-only, and their own output directory read/write. They run with no network,
a non-root UID, no capabilities, no privilege escalation, read-only root and
private bounded `/tmp`. Apptainer/Singularity uses the same mounts with
`--containall --no-home --no-mount hostfs,cwd,bind-paths --cleanenv` and verifies a
separate loopback-only network namespace before the payload. Extra runtime flags
are rejected because they could broaden mounts, privileges or networking.
Backend path mappings must preserve the admitted `artifacts/<job-id>/` tree
under the mapped home; per-directory remaps that broaden mounts are refused.
Explicit `container_network: host` is a site decision to enable networking.
Ordinary local processes and external transport wrappers remain trusted code;
containers on ordinary hardware do not protect plaintext from a privileged host.
Native embedded, Slurm and external runners have no OS mount or network isolation
provided by dsHPC: use only trusted site code, or select an approved container
adapter. Signing proves a pinned supervisor accepted the result; it does not
make an unconfined native process safe for untrusted code.

Kubernetes manifests use exact PVC `subPath` mounts for admitted inputs and own
output, a private memory `emptyDir`, no service-account token, disabled service
links, non-root UID/GID, RuntimeDefault seccomp, dropped capabilities, immutable
root and no privilege escalation. Commands and arguments are literal arrays.
For default network-off execution, the controller first applies a deny-ingress
and deny-egress NetworkPolicy selecting that job's pods, then creates the Job.
It refuses submission unless `kubernetes_network_policy_enforced: true` confirms
that the cluster CNI enforces the policy. Policy creation failure never starts a
pod. Site operators must ensure no other additive policy allows traffic for
these labels/namespace and verify isolation on the actual cluster. Kubernetes
`activeDeadlineSeconds` bounds the job. A site-owned supervisor outside the runner
pod signs completion; the pod never receives signing keys.

Runner configuration accepts only approved runtime environment knobs. Parameters
are carried in a protected request JSON (or legacy literal argv), never exported
as `DSHPC_CFG_*`. Worker/control credentials are absent from runner and scheduler
wrapper environments. Control wrappers must obtain their own scoped transport
credentials from an approved store. `env.log` records names/counts only; raw
runner stdout/stderr are discarded because code can echo sensitive data. Approved
output contracts and domain validation provide diagnostics without a patient-log
channel. External result acceptance additionally requires a pinned supervisor
signature; confidential delegation uses the separate attested broker policy.

The analyst boundary remains unchanged: private artifacts stay within the
approved processing boundary, returned results pass domain disclosure checks,
and observers receive coarse state and opaque output references, never images,
individual rows, credentials, raw logs or arbitrary runner output.
