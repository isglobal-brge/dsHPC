#!/bin/sh
set -eu
umask 0007
: "${DSHPC_CONFIG_FILE:?Set DSHPC_CONFIG_FILE to a mounted operator YAML file}"
exec Rscript /usr/local/lib/R/site-library/dsHPC/worker/main.R "$DSHPC_CONFIG_FILE"
