#!/usr/bin/env Rscript
# Usage: Rscript main.R /etc/dshpc/worker.yml
args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 1L || !file.exists(args[[1L]]) || dir.exists(args[[1L]]))
  stop("Usage: Rscript main.R <operator-config.yml>")
Sys.setenv(DSHPC_WORKER = "1", DSHPC_CONFIG_FILE = normalizePath(args[[1L]]))
library(dsHPC)
dsHPC:::.worker_main()
