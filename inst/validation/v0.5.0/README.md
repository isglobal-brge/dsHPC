# dsHPC 0.5.0 bounded validation

This directory retains small machine-readable receipts and the reproducible
storage benchmark. All generated payloads are synthetic and removed on exit.
`results.json` and the two `*-tests.csv` files record installed-package validation
at implementation commit `e2ea529`: 1,698 server assertions, 320 client assertions,
no failures/errors/warnings. Two live Docker tests and two optional Shiny UI tests
were explicitly skipped. The 13 Python protocol methods passed. Server package
check was OK; client check had one NOTE for unavailable optional Suggests.
Checks used R 4.2.2, testthat 3.2.3, Python 3.11.2 and cryptography 51.0.0 on Linux.
The supported minimum cryptography version was not separately tested here.

Run the installed-package suite from either package root, with an existing output
directory and a Python environment containing cryptography:

```
DSHPC_DISABLE_AUTOSTART=1 DSHPC_TEST_PYTHON=/path/to/venv/bin/python \
  PYTHONDONTWRITEBYTECODE=1 Rscript /path/to/dsHPC/inst/validation/v0.5.0/run-tests.R \
  dsHPC /path/to/results
```

Use `dsHPCClient` as the package argument from its root. Package checks were
separate `R CMD build --no-build-vignettes` / `R CMD check --no-manual --no-tests`
runs; the server additionally used `--ignore-vignettes`. Sweave chunks executed,
but no vignette PDF/manual was built because TeX was unavailable.

Run from the package root with `R_LIBS_USER` pointing to an installed dsHPC 0.5.0:

```
Rscript inst/validation/v0.5.0/benchmark-storage.R
```

`storage-timings.csv` measures initial and repeated controller opens/runtime
identity construction, SHA-256 manifests, and copy plus source/destination
verification. It varies bytes and file count independently up to 8 MiB / 128
files, five measurements each. The OS page cache is not flushed; `first_secs`
is an initial operation, not a cold-device benchmark. This shared-host result
is a small regression baseline, not a production throughput or scalability claim.

Python protocol tests use `cryptography` from an existing read-only virtualenv:

```
PYTHONDONTWRITEBYTECODE=1 /path/to/venv/bin/python -m unittest discover -s tests/delegation -v
```

The local external-worker emulator is a separate process. Its simulated
attestation proves protocol behavior only: **SIMULATED / NO HARDWARE
CONFIDENTIALITY**. Real RunPod, Slurm, Kubernetes CNI/container isolation,
Confidential Space TDX and confidential GPU trials remain separate operator
acceptance jobs. AMD SEV-SNP and confidential GPU key release fail closed until
supported verifiers exist. See `docs/DELEGATION.md`.
