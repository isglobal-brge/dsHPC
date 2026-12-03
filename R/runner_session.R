# Module: Session-Plane Runners
# Synchronous in-process steps. Registers outputs in DB.

#' @keywords internal
.run_session_step <- function(db, job_id, step_index, step, step_dir, input_dir,
                               attempt_id = NULL) {
  result <- tryCatch(.dshpc_with_private_umask({
    switch(step$type,
      resolve_dataset = .session_resolve_dataset(step, step_dir, db, job_id, step_index),
      assign_table = stop("Unsupported persisted session step: assign_table.", call. = FALSE),
      assign_resource = stop("Unsupported persisted session step: assign_resource.", call. = FALSE),
      assign_expr = stop("Unsupported persisted session step: assign_expr.", call. = FALSE),
      aggregate = stop("Unsupported persisted session step: aggregate.", call. = FALSE),
      emit            = .session_emit(step, step_dir, db, job_id, step_index),
      safe_summary    = .session_safe_summary(job_id, step_dir, input_dir, db, step_index),
      publish_asset   = .execute_publish(job_id, step, input_dir, db),
      publish_dataset = .execute_publish(job_id, step, input_dir, db),
      stop("Unknown session step type: ", step$type, call. = FALSE)
    )
  }), error = function(e) {
    if (isTRUE(as.logical(.store_get_job(db, job_id)$dag))) {
      .dag_fail_step(db, job_id, step_index, "Session step failed.",
        retry = FALSE, attempt_id = attempt_id)
      return(NULL)
    }
    .store_update_step(db, job_id, step_index, state = "failed",
      error_message = "Session step failed.",
      finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
    .store_update_job(db, job_id, state = "FAILED",
      error_message = "Session step failed.", worker_pid = NA_integer_,
      finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
    .db_log_event(db, job_id, "step_failed",
      list(step_index = step_index, error = "Session step failed."))
    return(NULL)
  })

  if (!is.null(result)) {
    if (!is.null(attempt_id)) {
      if (!.dag_reap_current(db, job_id, step_index, attempt_id)) {
        return(invisible(FALSE))
      }
      if (isTRUE(as.logical(.store_get_job(db, job_id)$cancel_requested))) {
        .dag_fail_step(db, job_id, step_index, "Cancelled", retry = FALSE,
          attempt_id = attempt_id)
        return(invisible(FALSE))
      }
    }
    output_ref <- file.path("artifacts", job_id,
                             sprintf("step_%03d", step_index), "output")
    .store_update_step(db, job_id, step_index, state = "done",
      output_ref = output_ref,
      finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
    if (isTRUE(as.logical(.store_get_job(db, job_id)$dag))) {
      .scheduler_release_step_lease(db, job_id, step_index)
    }
    .db_log_event(db, job_id, "step_done", list(step_index = step_index))
    .executor_advance(db, job_id)
  }
}

#' @keywords internal
.session_resolve_dataset <- function(step, step_dir, db, job_id, step_index) {
  dataset_id <- step$dataset_id
  if (is.null(dataset_id)) stop("resolve_dataset requires 'dataset_id'.", call. = FALSE)
  if (!requireNamespace("dsImaging", quietly = TRUE))
    stop("dsImaging package required for dataset resolution.", call. = FALSE)
  resolve_dataset <- utils::getFromNamespace("resolve_dataset", "dsImaging")
  manifest_path <- resolve_dataset(dataset_id)
  # Save result as loadable output
  out <- list(dataset_id = dataset_id, manifest_path = manifest_path)
  out_path <- file.path(step_dir, "output", "resolved.rds")
  saveRDS(out, out_path)
  .db_register_output(db, job_id, step_index, "resolved_dataset",
    "dataset_ref", out_path, safe_for_client = FALSE)
  out
}

#' @keywords internal
.session_emit <- function(step, step_dir, db, job_id, step_index) {
  output_name <- step$output_name %||% "output"
  value <- step$value
  out_path <- file.path(step_dir, "output", paste0(output_name, ".rds"))
  saveRDS(value, out_path)
  size <- file.info(out_path)$size

  # Emit outputs stay server-side -- NOT safe for client disclosure.
  # Use hpcLoadOutputInternal to load them into the server R session.
  .db_register_output(db, job_id, step_index, output_name,
    "emit_value", out_path, size_bytes = size, safe_for_client = FALSE,
    reuse_class = "server_reusable")

  list(type = "emit", name = output_name, path = out_path)
}

#' @keywords internal
.session_safe_summary <- function(job_id, step_dir, input_dir, db, step_index) {
  summary <- list()

  if (!is.null(input_dir) && dir.exists(input_dir)) {
    files <- list.files(input_dir, full.names = TRUE)
    summary$n_output_files <- length(files)

    # Count rows in output tables for summary reporting.
    for (f in files) {
      if (grepl("\\.csv$", f, ignore.case = TRUE)) {
        # Quoted fields may contain newlines, so physical lines are not rows.
        summary$n_samples <- tryCatch(
          nrow(utils::read.csv(f, stringsAsFactors = FALSE)),
          error = function(e) NA_integer_)
      } else if (grepl("\\.parquet$", f, ignore.case = TRUE)) {
        summary$n_samples <- tryCatch(
          nrow(arrow::read_parquet(f, as_data_frame = FALSE)),
          error = function(e) NA_integer_)
      }
    }
  }

  # Suppress small counts, then bucket counts above the disclosure floor.
  if (!is.null(summary$n_output_files)) {
    summary$n_output_files <- .safe_summary_count(summary$n_output_files)
  }
  if (!is.null(summary$n_samples)) {
    summary$n_samples <- .safe_summary_count(summary$n_samples)
  }

  out_path <- file.path(step_dir, "output", "summary.rds")
  saveRDS(summary, out_path)
  .db_register_output(db, job_id, step_index, "safe_summary",
    "summary", out_path, safe_for_client = TRUE)
  summary
}
