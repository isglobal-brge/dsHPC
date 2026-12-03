# Content identities are made by the data node, never trusted from runner JSON.
.dshpc_content_manifest <- function(path) {
  .dshpc_assert_symlink_free_tree(path)
  if (!file.exists(path)) stop("Output content is unavailable.", call. = FALSE)
  directory <- dir.exists(path)
  paths <- if (directory) list.files(path, all.files = TRUE, no.. = TRUE,
    recursive = TRUE, full.names = TRUE, include.dirs = TRUE) else path
  relative <- if (directory) substring(paths, nchar(path) + 2L) else "."
  ordering <- order(relative, method = "radix")
  entries <- lapply(ordering, function(i) {
    p <- paths[[i]]
    if (dir.exists(p)) return(list(path = relative[[i]], type = "directory"))
    # stat is local and bounded, and rejects hardlinks/special files before
    # digest opens them. Worker isolation remains the OS trust boundary.
    info <- .Call(C_dshpc_file_identity, normalizePath(p, mustWork = TRUE))
    if (!isTRUE(info$regular) || info$nlink != 1) {
      stop("Output content must contain only private regular files.", call. = FALSE)
    }
    hash <- digest::digest(p, algo = "sha256", file = TRUE)
    after <- .Call(C_dshpc_file_identity, normalizePath(p, mustWork = TRUE))
    if (!identical(info, after)) {
      stop("Output content changed during validation.", call. = FALSE)
    }
    list(path = relative[[i]], type = "file", bytes = info$size,
      sha256 = hash)
  })
  manifest <- list(version = 1L,
    type = if (directory) "directory" else "file", entries = entries)
  json <- as.character(jsonlite::toJSON(manifest, auto_unbox = TRUE,
    null = "null", digits = NA))
  list(sha256 = digest::digest(json, "sha256", serialize = FALSE), json = json)
}

.dshpc_verify_output <- function(row, job_id = row$job_id) {
  expected <- row$content_sha256
  if (!is.character(expected) || length(expected) != 1L || is.na(expected) ||
      !grepl("^[0-9a-f]{64}$", expected)) {
    stop("Output has no verified content identity; recompute it.", call. = FALSE)
  }
  path <- .dshpc_validate_job_artifact_path(row$path_or_ref, job_id,
    check_tree = TRUE)
  actual <- .dshpc_content_manifest(path)
  if (!identical(actual$sha256, expected)) {
    stop("Output content integrity check failed.", call. = FALSE)
  }
  invisible(path)
}

.dshpc_verify_job_outputs <- function(db, job_id, step_index = NULL) {
  sql <- "SELECT * FROM outputs WHERE job_id = ?"
  params <- list(job_id)
  if (!is.null(step_index)) {
    sql <- paste(sql, "AND step_index = ?")
    params <- c(params, list(as.integer(step_index)))
  }
  rows <- DBI::dbGetQuery(db, sql, params = params)
  if (!nrow(rows)) return(FALSE)
  isTRUE(tryCatch({
    for (i in seq_len(nrow(rows))) .dshpc_verify_output(as.list(rows[i, ]), job_id)
    steps <- DBI::dbGetQuery(db, paste(
      "SELECT output_ref, output_sha256 FROM steps WHERE job_id = ?",
      if (!is.null(step_index)) "AND step_index = ?" else ""), params = params)
    for (i in seq_len(nrow(steps))) {
      if (is.na(steps$output_ref[i]) || !nzchar(steps$output_ref[i])) next
      path <- .dshpc_resolve_job_artifact_ref(steps$output_ref[i], job_id,
        check_tree = TRUE)
      if (is.na(steps$output_sha256[i]) ||
          !identical(.dshpc_content_manifest(path)$sha256, steps$output_sha256[i])) {
        return(FALSE)
      }
    }
    TRUE
  }, error = function(e) FALSE))
}
