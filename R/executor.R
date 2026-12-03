# Module: Step Execution
# Called by worker daemon or inline for session-only jobs.

.BLOCKED_ENV_VARS <- c("PATH", "HOME", "TMPDIR", "TMP", "TEMP", "USER", "SHELL",
  "LD_PRELOAD", "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH",
  "DYLD_INSERT_LIBRARIES", "PYTHONPATH", "PYTHONSTARTUP",
  "BASH_ENV", "ENV", "CDPATH", "IFS")

# The generic dsHPC client boundary has one closed count-only schema. Domain
# packages expose any richer aggregates through their own disclosure methods.
.CLIENT_SAFE_KINDS <- "summary"

#' Execute the current step of a job
#' @keywords internal
.executor_run_step <- function(db, job_id, step_index, spec,
                               attempt_id = NULL) {
  .dshpc_assert_runtime_identity(spec)
  .dshpc_assert_unit_dispatchable(spec)
  settings <- .dshpc_settings_for_spec(spec)
  step <- spec$steps[[step_index]]
  if (identical(step$plane, "artifact")) {
    .reset_failed_step_attempt(db, job_id, step_index)
  }
  step_dir <- .ensure_step_dir(job_id, step_index)
  input_dir <- .resolve_step_input(db, job_id, step_index, step, step_dir,
    implicit_previous = is.null(spec$dag_compiled))

  step_hash <- NA_character_
  if (.step_cache_enabled_for_job(db, job_id, step)) {
    step_hash <- .step_cache_hash(step, input_dir,
      execution_unit = spec$.dshpc_unit %||% NULL,
      reuse_fingerprint = spec$reuse_fingerprint %||% NULL)
    cached <- .step_cache_find(db, step_hash, current_job_id = job_id)
    if (!is.null(cached) &&
        .step_cache_apply(db, job_id, step_index, step_hash, cached, step_dir)) {
      .executor_advance(db, job_id)
      return(invisible(TRUE))
    }
    inflight <- .step_cache_inflight_find(db, step_hash,
      current_job_id = job_id)
    if (!is.null(inflight)) {
      waiting <- .step_cache_wait_for_inflight(db, job_id, step_index,
        step_hash, inflight)
      if (isTRUE(waiting)) return(invisible(TRUE))
    }
  }

  .store_update_step(db, job_id, step_index, state = "running",
    step_hash = step_hash,
    cache_hit = 0L,
    cache_source_job_id = NA_character_,
    cache_source_step_index = NA_integer_,
    error_message = NA_character_,
    started_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))

  if (identical(step$plane, "session")) {
    .run_session_step(db, job_id, step_index, step, step_dir, input_dir,
      attempt_id = attempt_id)
  } else {
    .run_artifact_step(db, job_id, step_index, step, step_dir, input_dir,
      settings = settings, attempt_id = attempt_id)
  }
}

#' Advance after step success
#' @keywords internal
.executor_advance <- function(db, job_id) {
  job <- .store_get_job(db, job_id)
  if (is.null(job)) return()
  if (isTRUE(as.logical(job$dag))) {
    # The ready-set loop advances DAGs after reconciling the current batch.
    return(invisible(TRUE))
  }
  current <- as.integer(job$step_index)
  total <- as.integer(job$total_steps)

  if (current >= total) {
    .build_job_result(db, job_id)
    .store_update_job(db, job_id, state = "FINISHED", worker_pid = NA_integer_,
      finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
    .scheduler_release_leases(db, job_id)
    .db_log_event(db, job_id, "finished")
    return()
  }

  next_idx <- current + 1L
  spec <- .store_get_spec(db, job_id)
  continued <- tryCatch({
    .dshpc_assert_unit_dispatchable(spec)
    TRUE
  }, dshpc_unit_unavailable = function(e) FALSE)
  if (!isTRUE(continued)) {
    .executor_fail_unavailable_unit(db, job_id)
    return(invisible(FALSE))
  }
  .store_update_job(db, job_id, step_index = next_idx)
  .executor_run_step(db, job_id, next_idx, spec)
}

.executor_fail_unavailable_unit <- function(db, job_id) {
  now <- format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC")
  tryCatch(.scheduler_release_leases(db, job_id), error = function(e) NULL)
  .store_update_job(db, job_id, state = "FAILED",
    error_message = "Execution unit became unavailable",
    worker_pid = NA_integer_, finished_at = now)
  .db_log_event(db, job_id, "execution_unit_unavailable")
  invisible(FALSE)
}

#' Kill a worker process
#' @return Invisibly, `"terminated"`, `"requested"`, or `"failed"`.
#' @keywords internal
.executor_kill <- function(db, job_id, settings = NULL) {
  job <- .store_get_job(db, job_id)
  if (!is.null(job) && isTRUE(as.logical(job$dag))) {
    return(.executor_kill_dag(db, job_id, settings))
  }
  if (is.null(settings)) {
    spec <- .store_get_spec(db, job_id)
    settings <- if (is.null(spec)) .dshpc_settings() else
      .dshpc_settings_for_spec(spec)
  }
  if (!is.null(job)) {
    step <- DBI::dbGetQuery(db,
      "SELECT external_backend, external_id FROM steps
       WHERE job_id = ? AND step_index = ?",
      params = list(job_id, as.integer(job$step_index %||% 0L)))
    if (nrow(step) > 0 && !is.na(step$external_id[1]) &&
        nzchar(step$external_id[1])) {
      accepted <- .backend_cancel_step(step$external_backend[1],
        step$external_id[1], settings = settings)
      if (!isTRUE(accepted)) return(invisible("failed"))
      .store_update_step(db, job_id, as.integer(job$step_index),
        external_status = "CANCEL_REQUESTED")
      return(invisible("requested"))
    }
  }
  if (!is.null(job) && !is.na(job$worker_pid)) {
    pid <- as.integer(job$worker_pid)
    terminated <- .terminate_pid(pid)
    step_dir <- file.path(.dshpc_home(), "artifacts", job_id,
                          sprintf("step_%03d",
                                  as.integer(job$step_index %||% 0L)))
    child_pid <- file.path(step_dir, "child.pid")
    if (file.exists(child_pid)) {
      child <- tryCatch(as.integer(readLines(child_pid, n = 1, warn = FALSE)),
                        error = function(e) NA_integer_)
      terminated <- isTRUE(.terminate_pid(child)) && isTRUE(terminated)
    }
    if (!isTRUE(terminated)) return(invisible("failed"))
    .scheduler_release_leases(db, job_id)
    .store_update_job(db, job_id, worker_pid = NA_integer_)
    return(invisible("terminated"))
  }
  invisible("terminated")
}

#' Build the final result object for a completed job
#'
#' DISCLOSURE RULE: Only outputs of kind "summary" can have their values
#' returned to the client via hpcResultDS(). All other outputs (emit_value,
#' artifact_file, domain aggregates, etc.)
#' are listed by name/kind only -- their values stay server-side and
#' must be loaded via hpcLoadOutputInternal() or published as assets.
#'
#' @keywords internal
.build_job_result <- function(db, job_id) {
  home <- .dshpc_home()
  result_dir <- file.path(home, "artifacts", job_id, "result")
  if (.dshpc_path_is_symlink(result_dir)) {
    stop("Job result storage is unavailable.", call. = FALSE)
  }
  .dshpc_with_private_umask(dir.create(
    result_dir, recursive = TRUE, showWarnings = FALSE, mode = "0770"))
  if (!dir.exists(result_dir)) {
    stop("Job result storage is unavailable.", call. = FALSE)
  }
  .dshpc_validate_job_artifact_path(result_dir, job_id, check_tree = TRUE)
  tryCatch(Sys.chmod(result_dir, "0770", use_umask = FALSE),
           error = function(e) NULL)

  safe_result <- list(ready = TRUE)

  # Only the closed count-summary schema crosses this generic boundary.
  safe_outputs <- DBI::dbGetQuery(db,
    "SELECT name, kind, path_or_ref, content_sha256 FROM outputs
     WHERE job_id = ?
       AND safe_for_client = 1
       AND kind = 'summary'",
    params = list(job_id))

  if (nrow(safe_outputs) > 0) {
    safe_result$summaries <- lapply(seq_len(nrow(safe_outputs)), function(i) {
      row <- safe_outputs[i, ]
      .dshpc_verify_output(as.list(row), job_id)
      out <- list(name = row$name, kind = row$kind)
      path <- .dshpc_validate_job_artifact_path(row$path_or_ref, job_id,
        check_tree = TRUE)
      if (grepl("\\.rds$", path)) {
        value <- tryCatch(
          suppressWarnings(readRDS(path)),
          error = function(e) stop(
            "A client-safe result could not be read.", call. = FALSE))
        if (!.dshpc_client_safe_value(value, row$kind)) {
          stop("A client-safe result failed disclosure validation.",
            call. = FALSE)
        }
        out$value <- value
      }
      out
    })
  }

  # Unsafe output names can themselves contain record identifiers. Only
  # explicitly client-safe outputs are discoverable through the result API.
  safe_result$available_outputs <- if (nrow(safe_outputs) > 0) {
    lapply(seq_len(nrow(safe_outputs)), function(i) {
      list(name = safe_outputs$name[i], kind = safe_outputs$kind[i])
    })
  } else list()

  result_path <- file.path(result_dir, "result.rds")
  tmp <- tempfile(pattern = ".result-", tmpdir = result_dir,
                  fileext = ".rds")
  on.exit(unlink(tmp, force = TRUE), add = TRUE)
  .dshpc_with_private_umask(saveRDS(safe_result, tmp))
  tryCatch(Sys.chmod(tmp, "0660", use_umask = FALSE),
           error = function(e) NULL)
  if (!file.rename(tmp, result_path)) {
    stop("Job result storage is unavailable.", call. = FALSE)
  }
  safe_result
}

# --- Helpers ---

#' Remove durable state and files from a failed artifact attempt before retry
#' @keywords internal
.reset_failed_step_attempt <- function(db, job_id, step_index,
                                        transaction = TRUE) {
  previous <- DBI::dbGetQuery(db,
    "SELECT state FROM steps WHERE job_id = ? AND step_index = ?",
    params = list(job_id, as.integer(step_index)))
  if (nrow(previous) != 1L ||
      !previous$state[1] %in% c("failed", "retry_pending")) {
    return(invisible(FALSE))
  }

  step_dir <- file.path(.dshpc_home(), "artifacts", job_id,
                        sprintf("step_%03d", as.integer(step_index)))
  if (file.exists(step_dir) || dir.exists(step_dir) ||
      .dshpc_path_is_symlink(step_dir)) {
    if (.dshpc_path_is_symlink(step_dir)) {
      stop("Job artifact storage is unavailable.", call. = FALSE)
    }
    step_dir <- .dshpc_validate_job_artifact_path(step_dir, job_id,
      check_tree = FALSE)
    unlink(step_dir, recursive = TRUE, force = TRUE)
    if (file.exists(step_dir) || dir.exists(step_dir) ||
        .dshpc_path_is_symlink(step_dir)) {
      stop("Failed artifact attempt could not be reset.", call. = FALSE)
    }
  }

  if (transaction) DBI::dbExecute(db, "BEGIN IMMEDIATE")
  tryCatch({
    DBI::dbExecute(db,
      "DELETE FROM outputs WHERE job_id = ? AND step_index = ?",
      params = list(job_id, as.integer(step_index)))
    .store_update_step(db, job_id, step_index,
      state = "pending",
      output_ref = NA_character_,
      started_at = NA_character_,
      finished_at = NA_character_,
      exit_code = NA_integer_,
      error_class = NA_character_,
      error_message = NA_character_,
      external_backend = NA_character_,
      external_id = NA_character_,
      external_status = NA_character_,
      worker_pid = NA_integer_, attempt_id = NA_character_,
      launch_owner_pid = NA_integer_)
    if (transaction) DBI::dbExecute(db, "COMMIT")
  }, error = function(e) {
    if (transaction) {
      tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e2) NULL)
    }
    stop(e)
  })
  invisible(TRUE)
}

#' @keywords internal
.ensure_step_dir <- function(job_id, step_index) {
  home <- .dshpc_home()
  job_dir <- file.path(home, "artifacts", job_id)
  step_dir <- file.path(job_dir, sprintf("step_%03d", step_index))
  out_dir <- file.path(step_dir, "output")
  if (any(.dshpc_path_is_symlink(c(job_dir, step_dir, out_dir)))) {
    stop("Job artifact storage is unavailable.", call. = FALSE)
  }
  # Create with permissive mode so both worker and DS sessions can access
  .dshpc_with_private_umask(dir.create(
    job_dir, recursive = TRUE, showWarnings = FALSE, mode = "0770"))
  .dshpc_with_private_umask(dir.create(
    out_dir, recursive = TRUE, showWarnings = FALSE, mode = "0770"))
  .dshpc_validate_job_artifact_path(step_dir, job_id, check_tree = TRUE)
  # Ensure the dirs are writable even if already existed with restrictive perms
  tryCatch(Sys.chmod(job_dir, "0770", use_umask = FALSE),
           error = function(e) NULL)
  tryCatch(Sys.chmod(step_dir, "0770", use_umask = FALSE),
           error = function(e) NULL)
  tryCatch(Sys.chmod(out_dir, "0770", use_umask = FALSE),
           error = function(e) NULL)
  step_dir
}

#' @keywords internal
.resolve_step_input <- function(db, job_id, step_index, step_spec, step_dir = NULL,
                                implicit_previous = TRUE) {
  if (!is.null(step_spec$inputs)) {
    refs <- .normalize_step_input_refs(step_spec$inputs)
    refs <- refs[!is.na(vapply(refs, `[[`, integer(1), "step"))]
    named_output <- any(vapply(refs, function(ref) !is.null(ref$output), logical(1)))
    if (named_output && !is.null(step_dir)) {
      return(.stage_step_inputs(db, job_id, refs, step_dir))
    }
    if (length(refs) == 1L) {
      path <- .step_output_path(db, job_id, refs[[1]]$step,
        output = refs[[1]]$output)
      if (!is.null(path)) return(path)
    }
    if (length(refs) > 1L && !is.null(step_dir)) {
      return(.stage_step_inputs(db, job_id, refs, step_dir))
    }
  }
  if (isTRUE(implicit_previous) && step_index > 1L) {
    path <- .step_output_path(db, job_id, step_index - 1L)
    if (!is.null(path)) return(path)
  }
  NULL
}

#' @keywords internal
.normalize_step_input_refs <- function(inputs) {
  if (is.null(inputs)) return(list())
  if (is.numeric(inputs)) {
    return(lapply(as.integer(inputs), function(i) list(step = i, name = paste0("step_", i))))
  }
  if (!is.list(inputs)) return(list())
  nm <- names(inputs) %||% rep("", length(inputs))
  out <- list()
  for (i in seq_along(inputs)) {
    item <- inputs[[i]]
    name <- nm[[i]]
    if (is.numeric(item) && length(item) == 1) {
      step <- as.integer(item)
      out[[length(out) + 1L]] <- list(
        step = step,
        name = if (nzchar(name)) name else paste0("step_", step))
    } else if (is.list(item)) {
      step <- item$step %||% item$step_index
      if (!is.null(step)) {
        out[[length(out) + 1L]] <- list(
          step = as.integer(step),
          name = item$name %||% if (nzchar(name)) name else paste0("step_", step),
          output = item$output %||% item$output_name %||% NULL,
          ref = item$ref %||% item$node %||% item$id %||% NULL)
      }
    }
  }
  out
}

#' @keywords internal
.step_output_path <- function(db, job_id, step_index, output = NULL) {
  if (!is.null(output)) {
    output <- .validate_identifier(output, "Upstream output")
    row <- DBI::dbGetQuery(db,
      "SELECT * FROM outputs WHERE job_id = ? AND step_index = ? AND name = ?
        ORDER BY id DESC LIMIT 1",
      params = list(job_id, as.integer(step_index), output))
    if (nrow(row) != 1L) stop("Requested upstream output is unavailable.", call. = FALSE)
    return(.dshpc_verify_output(as.list(row[1, ]), job_id))
  }
  row <- DBI::dbGetQuery(db,
    "SELECT output_ref, output_sha256 FROM steps WHERE job_id = ? AND step_index = ?",
    params = list(job_id, as.integer(step_index)))
  if (nrow(row) == 0 || is.na(row$output_ref[1])) return(NULL)
  path <- .dshpc_resolve_job_artifact_ref(row$output_ref[1], job_id,
    check_tree = TRUE)
  if (is.na(row$output_sha256[1]) ||
      !identical(.dshpc_content_manifest(path)$sha256, row$output_sha256[1]))
    stop("Upstream output content integrity check failed.", call. = FALSE)
  path
}

#' @keywords internal
.stage_step_inputs <- function(db, job_id, refs, step_dir) {
  step_dir <- .dshpc_validate_job_artifact_path(step_dir, job_id,
    check_tree = TRUE)
  input_root <- file.path(step_dir, "input")
  if (dir.exists(input_root)) unlink(input_root, recursive = TRUE, force = TRUE)
  .dshpc_with_private_umask(dir.create(
    input_root, recursive = TRUE, showWarnings = FALSE, mode = "0770"))

  manifest <- list()
  used_names <- character(0)
  for (i in seq_along(refs)) {
    ref <- refs[[i]]
    source <- .step_output_path(db, job_id, ref$step, output = ref$output)
    if (is.null(source)) next
    name <- .sanitize_input_name(ref$name %||% paste0("input_", i))
    if (name %in% used_names) name <- paste0(name, "_", i)
    used_names <- c(used_names, name)
    target <- file.path(input_root, name)
    # Copies keep the staged input self-contained. Symlinks could be swapped
    # after validation or point a later runner outside this job's artifacts.
    .copy_input_tree(source, target,
      target_root = file.path(.dshpc_home(), "artifacts"))
    manifest[[name]] <- list(
      step = as.integer(ref$step),
      ref = ref$ref %||% NA_character_,
      output = ref$output %||% NULL,
      source = source,
      path = target
    )
  }
  manifest_path <- file.path(input_root, "inputs.json")
  .dshpc_with_private_umask(jsonlite::write_json(manifest, manifest_path,
    auto_unbox = TRUE, pretty = TRUE))
  tryCatch(Sys.chmod(manifest_path, "0660", use_umask = FALSE),
           error = function(e) NULL)
  input_root
}

#' @keywords internal
.copy_input_tree <- function(source, target, target_root = NULL) {
  .dshpc_assert_symlink_free_tree(source)
  .dshpc_assert_artifact_budget(source, "input")
  if (!is.null(target_root)) {
    .dshpc_validate_storage_target(target, target_root)
  }
  if (.dshpc_path_is_symlink(target)) {
    stop("Artifact copy target failed validation.", call. = FALSE)
  }
  if (dir.exists(source)) {
    .dshpc_with_private_umask(dir.create(
      target, recursive = TRUE, showWarnings = FALSE, mode = "0770"))
    files <- list.files(source, all.files = TRUE, no.. = TRUE, full.names = TRUE)
    for (f in files) {
      copied <- .dshpc_with_private_umask(file.copy(f, target,
        recursive = TRUE, copy.date = TRUE, copy.mode = FALSE,
        overwrite = TRUE))
      if (!all(copied)) {
        stop("Artifact copy failed.", call. = FALSE)
      }
    }
  } else if (file.exists(source)) {
    .dshpc_with_private_umask(dir.create(dirname(target), recursive = TRUE,
      showWarnings = FALSE, mode = "0770"))
    copied <- .dshpc_with_private_umask(file.copy(source, target,
      overwrite = TRUE, copy.date = TRUE, copy.mode = FALSE))
    if (!isTRUE(copied)) stop("Artifact copy failed.", call. = FALSE)
  }
  .dshpc_assert_symlink_free_tree(target)
  invisible(target)
}

#' @keywords internal
.sanitize_input_name <- function(x) {
  x <- as.character(x %||% "input")[1]
  x <- gsub("[^A-Za-z0-9_.-]+", "_", x)
  x <- sub("^[._-]+", "", x)
  if (!nzchar(x)) "input" else x
}
