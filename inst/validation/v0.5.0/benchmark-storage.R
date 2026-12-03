# Run from the package root with the installed package or pkgload namespace.
# Small synthetic files only; temporary storage is deleted on every exit.
library(dsHPC)
root <- tempfile('dshpc-bench-')
dir.create(root, mode='0700')
run <- function() {
  on.exit(unlink(root, recursive=TRUE), add=TRUE)
  for (d in c('artifacts','runners','publish','locks','staging')) dir.create(file.path(root,d))
  old <- options(dshpc.home=root, dshpc.worker_autostart=FALSE,
    dshpc.runtime_revision=strrep('a',64), dshpc.config_file='')
  on.exit(options(old), add=TRUE)
  bench <- function(fn, n=5L) vapply(seq_len(n), function(i) unname(system.time(fn())[['elapsed']]), numeric(1))
  rows <- list()
  keep <- function(operation, files, bytes, samples) {
    rows[[length(rows)+1L]] <<- data.frame(operation=operation, files=files,
      bytes=bytes, first_secs=samples[1], warm_median_secs=median(samples[-1]),
      max_secs=max(samples), repeats=length(samples))
  }
  keep('catalogue_open',0,0,bench(function() { db<-dsHPC:::.db_connect(); dsHPC:::.db_close(db) }))
  spec <- list(steps=list(list(type='emit',plane='session',value=1L)), label='dsHPC_bench')
  keep('runtime_identity',0,0,bench(function() dsHPC:::.dshpc_runtime_identity(spec,'dsHPC')))
  for (shape in list(c(1L,65536L),c(1L,1048576L),c(16L,65536L),c(128L,8192L),c(1L,8388608L))) {
    folder <- file.path(root,'payload'); dir.create(folder)
    payload <- as.raw(rep(1:255,length.out=shape[2]))
    for (i in seq_len(shape[1])) writeBin(payload,file.path(folder,sprintf('%04d.bin',i)))
    keep('manifest_sha256',shape[1],prod(shape),bench(function() dsHPC:::.dshpc_content_manifest(folder)))
    copy <- file.path(root,'copy')
    keep('verified_copy',shape[1],prod(shape),bench(function() {
      digest<-dsHPC:::.dshpc_content_manifest(folder)$sha256
      dsHPC:::.copy_input_tree(folder,copy)
      stopifnot(identical(digest,dsHPC:::.dshpc_content_manifest(copy)$sha256))
      unlink(copy,recursive=TRUE)
    }))
    unlink(folder,recursive=TRUE)
  }
  output <- do.call(rbind,rows)
  write.csv(output,'inst/validation/v0.5.0/storage-timings.csv',row.names=FALSE)
  print(output,row.names=FALSE)
}
run()
