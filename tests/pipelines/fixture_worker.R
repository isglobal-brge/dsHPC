# Test harness only: bounded stand-in for the separately supervised site worker.
args <- commandArgs(trailingOnly = TRUE)
pkgload::load_all(args[[1L]], quiet = TRUE)
options(readRDS(args[[2L]]))
db <- dsHPC:::.db_connect()
deadline <- Sys.time() + 30
while (Sys.time() < deadline && !file.exists(args[[3L]])) {
  dsHPC:::.worker_dispatch(db)
  dsHPC:::.worker_reap(db)
  Sys.sleep(0.05)
}
dsHPC:::.db_close(db)
