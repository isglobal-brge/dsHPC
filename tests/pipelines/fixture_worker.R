# Test harness only: bounded stand-in for the separately supervised site worker.
args <- commandArgs(trailingOnly = TRUE)
if (file.exists(file.path(args[[1L]], "Meta", "package.rds"))) {
  library(dsHPC, lib.loc = dirname(args[[1L]]))
} else {
  # pkgload maps system.file() to the source package's inst directory.
  pkgload::load_all(dirname(args[[1L]]), quiet = TRUE)
}
options(readRDS(args[[2L]]))
db <- dsHPC:::.db_connect()
deadline <- Sys.time() + 30
while (Sys.time() < deadline && !file.exists(args[[3L]])) {
  dsHPC:::.worker_dispatch(db)
  dsHPC:::.worker_reap(db)
  Sys.sleep(0.05)
}
dsHPC:::.db_close(db)
