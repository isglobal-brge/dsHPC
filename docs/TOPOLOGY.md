# Supported control-plane topologies

A dsHPC catalogue belongs to one control host on a local filesystem. Multiple R
sessions and one supervised controller worker may use its SQLite WAL database
on that host. Give each approved study or trust domain a separate operator
configuration, home, runner registry, signing keys and process identity. A
profile label alone provides no operating-system isolation.

The runtime inspects the longest matching Linux mount in `/proc/self/mountinfo`
and admits only known local filesystem types. NFS, SMB, Ceph, Lustre, 9p and
unknown types fail closed. On platforms without mount information an operator
must declare `sqlite_filesystem`; that assertion does not make network storage
safe. The `.controller-host` file pins the hardware/machine identity. Minimal
containers without a readable persistent host identifier use the kernel boot
identity. Their ownership claim requires offline renewal after a host reboot.
Host detection prevents accidental unsupported deployment; it cannot protect
against a privileged operator falsifying host identity or mount information.

For an intentional migration or boot-identity renewal: stop every API and worker
using the catalogue, take one consistent SQLite backup with its artifacts and
configuration, verify that the old host cannot resume writes, then remove the
owner marker on the destination and open the catalogue once. Do not copy a live
WAL database without its WAL state. Restoring to a second active controller is
unsupported. Never delete an ownership lock while another process may hold it.

External executors receive only admitted job artifacts. They must not mount the
catalogue, runner registry, broker state, signing keys or sibling jobs. Sharing
artifact transport storage does not authorize sharing SQLite between hosts.
For multiple control hosts, put a single control service in front of this
catalogue or implement a supported server database; mounting the same home on
each Rock host is not supported.

Use a supervised worker with `DSHPC_CONFIG_FILE` and the same typed YAML as the
server. The file is authoritative over session options. Autostart defaults to
false. Queuing a job does not start a worker when it is disabled. Active worker
configuration mismatch rejects submission; runtime seals reject queued work if
configuration or delegation policy changes before execution or reuse. Drain
jobs before planned configuration changes. See the operator configuration
example and `SDK.md` for development-only execution.

Published references pin their source jobs against ordinary expiry. Configure
finite queue/artifact budgets, monitor storage and archive or retire domain
references through the domain's authorization policy. Admission stops at the
free-space watermark. There is no automatic permission to delete referenced
scientific results just to admit new work.
