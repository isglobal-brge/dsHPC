# Scheduler/control subprocesses use literal argv, independent wall time and
# output bounds. Unknown/failed status is handled conservatively by callers.
.dshpc_system2 <- function(command, args = character(), stdout = "", stderr = "",
                           env = character(), input = NULL,
                           timeout = .dshpc_option("backend_command_timeout_secs", 10)) {
  timeout <- .dshpc_parse_option("backend_command_timeout_secs", timeout)
  limit <- .dshpc_option("backend_max_output_bytes", 65536L)
  # Scheduler wrappers are trusted control-plane programs, but credentials are
  # never ambient. A wrapper obtains its scoped transport credential from its
  # own approved store; the API session environment is not forwarded.
  allowed <- c("PATH", "LANG", "LC_ALL", "LC_CTYPE", "TZ")
  inherited <- Sys.getenv(allowed)
  inherited <- inherited[nzchar(inherited)]
  if (!"PATH" %in% names(inherited)) inherited[["PATH"]] <- "/usr/local/bin:/usr/bin:/bin"
  if (length(env)) {
    pieces <- regexpr("=", env, fixed = TRUE)
    if (any(pieces < 2L)) stop("Invalid control command environment.", call. = FALSE)
    nms <- substring(env, 1L, pieces - 1L)
    inherited[nms] <- substring(env, pieces + 1L)
  }
  input_file <- NULL
  if (!is.null(input)) {
    payload <- paste0(paste(input, collapse = "\n"), "\n")
    if (nchar(payload, type = "bytes") > .dshpc_option("max_spec_bytes", 1048576L))
      stop("Control command input exceeds its size limit.", call. = FALSE)
    input_file <- tempfile("dshpc-control-input-")
    on.exit(unlink(input_file), add = TRUE)
    .dshpc_with_private_umask(writeLines(payload, input_file, useBytes = TRUE))
  }
  proc <- processx::process$new(command, args = as.character(args),
    stdin = input_file, stdout = "|", stderr = "|",
    env = inherited, cleanup = TRUE, cleanup_tree = TRUE)
  on.exit(tryCatch(proc$kill_tree(), error = function(e) NULL), add = TRUE)
  started <- proc.time()[["elapsed"]]
  out <- err <- ""
  status <- 0L
  repeat {
    proc$poll_io(20L)
    out <- paste0(out, proc$read_output(8192L))
    err <- paste0(err, proc$read_error(8192L))
    if (nchar(out, type = "bytes") + nchar(err, type = "bytes") > limit) {
      status <- 125L
      break
    }
    if (proc.time()[["elapsed"]] - started >= timeout) {
      status <- 124L
      break
    }
    if (!proc$is_alive() && !proc$is_incomplete_output() && !proc$is_incomplete_error()) {
      status <- proc$get_exit_status() %||% 127L
      break
    }
  }
  if (status %in% c(124L, 125L)) {
    proc$kill_tree()
    out <- ""
    err <- if (status == 124L) "Control command timed out." else "Control command output limit exceeded."
  }
  lines <- function(x) if (nzchar(x)) strsplit(sub("\n$", "", x), "\n", fixed = TRUE)[[1L]] else character()
  if (is.character(stdout) && length(stdout) == 1L && nzchar(stdout)) writeLines(lines(out), stdout)
  if (is.character(stderr) && length(stderr) == 1L && nzchar(stderr)) writeLines(lines(err), stderr)
  if (isTRUE(stdout) || isTRUE(stderr)) {
    value <- c(if (isTRUE(stdout)) lines(out), if (isTRUE(stderr)) lines(err))
    if (status != 0L) attr(value, "status") <- as.integer(status)
    return(value)
  }
  as.integer(status)
}
