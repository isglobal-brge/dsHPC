# Content integrity and operator authentication

Schema 4 stores a SHA-256 manifest for every registered file or directory and a
whole-output-directory digest for each completed step. Manifests include sorted
relative names, file lengths, content digests and empty directories. Symbolic
links, multiply linked files and special files are rejected. Reading a reusable
output, publishing it, attaching to completed work and copying a cached result
verify the recorded identities. Copied results are checked again before they
are registered. Adding an unregistered file changes the whole-step identity.

The upgrade never blesses old bytes by hashing them for the first time: existing
unhashed output rows remain unverified and cannot be reused or loaded. Recompute
under 0.5.0. Domain-owned opaque references still require the provider's own
integrity and authorization checks; dsHPC cannot hash a provider's opaque ID.
Registry hashes detect corruption but do not authenticate a remote worker.
External results additionally require the signed, attempt-bound delegation
protocol and one-time controller acceptance before registration. Ordinary local
execution remains a trusted process boundary; administrators with write access
to both the catalogue and artifacts can replace hashes as well as bytes.

Admin methods remain operator-only and disabled without configured credentials.
Use a separate platform profile/channel over TLS. dsHPC's current transport still
carries a bearer in an encoded expression; upstream platform audit logging must
redact it. Do not add these methods to a broad analyst allowlist.

Prefer `admin_key_file` to a plaintext `admin_key` option/environment variable.
The private file must have mode 0600 and contain at most two SHA-256 token hashes:

```json
{"schema_version":1,"keys":[
  {"sha256":"<64 lowercase hex characters for current token>"},
  {"sha256":"<64 lowercase hex characters for retiring token>",
   "expires_at":"2027-01-01T00:00:00Z"}
]}
```

Generate high-entropy tokens (at least 32 random bytes), hash the exact token
string with SHA-256 and supply it through the operator credential channel.
Rotate by atomically replacing the file with the new hash and a bounded overlap
for the retiring hash; remove the retiring hash after the overlap. The file is
read for every operation, so rotation does not require worker restart. Never
place tokens in runner declarations, parameters, logs or checked-in examples.

Comparison operates on two fixed-size digest slots using a native accumulator
without early exit; unused slots cannot authenticate. Expired keys are refused.
The durable `admin_auth_limit` (60 attempts per minute by default) bounds the
operator channel across sessions on the controller. It is a site-wide resource
bound, not an authenticated per-person quota, and can itself be exhausted by an
unauthorized caller; restrict the platform endpoint accordingly. Plaintext
legacy `admin_key` configuration remains a migration adapter and should be
replaced by the private hash file.
