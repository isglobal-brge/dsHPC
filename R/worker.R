# Module: Worker Daemon
# External process. NOT started from .onAttach().
# Started by admin via: Rscript inst/worker/main.R /etc/dshpc/worker.yml
# Or by helper: dsHPC:::.dshpc_worker_start()
# Supervised by systemd, Docker restart policy, or cron.

#' Start the worker daemon (admin/setup helper, NOT auto-start)
#' @param explicit Whether an administrator explicitly requested startup. When
#'   FALSE, startup also requires the autostart policy to permit it.
#' @keywords internal
.dshpc_worker_start <- function(explicit = TRUE) {
  if (!isTRUE(explicit) && !.dshpc_should_autostart_worker()) return(invisible(FALSE))
  config <- .dshpc_load_config(required = TRUE)
  home <- .dshpc_home()
  active <- tryCatch({
    db <- .db_connect()
    on.exit(.db_close(db), add = TRUE)
    leader <- .scheduler_worker_leader(db)
    if (!is.null(leader) && !.leader_process_alive(db, leader)) {
      .mark_workers_stopped(worker_ids = leader$holder)
      leader <- NULL
    }
    leader
  }, error = function(e) NULL)
  if (!is.null(active)) {
    message("dsHPC worker already running for cell (", active$holder, ")")
    return(invisible(active$holder))
  }

  pid_file <- file.path(home, "worker.pid")
  if (file.exists(pid_file)) {
    pid <- tryCatch(as.integer(readLines(pid_file, n = 1, warn = FALSE)),
                     error = function(e) NA_integer_)
    if (.pid_is_alive(pid)) {
      message("dsHPC worker already running (PID ", pid, ")")
      return(invisible(NULL))
    }
    unlink(pid_file)
  }
  log_file <- file.path(home, "worker.log")
  worker_script <- system.file("worker", "main.R", package = "dsHPC")

  # Spawn the worker as a detached process via setsid + nohup so that it does
  # not inherit Rserve's session/process group. Some embedded R hosts
  # (Rserve under Rosetta amd64-on-arm64) propagate process state to grand-
  # children through processx in ways that break torch's MKL loader; running
  # the daemon under its own session sidesteps that entirely.
  #
  # MKL workaround vars are also exported so any nested torch loads in the
  # daemon itself inherit them. They are no-ops on native hosts.
  rscript <- file.path(R.home("bin"), "Rscript")
  setsid <- Sys.which("setsid")
  if (!nzchar(setsid)) setsid <- NULL
  r_libs <- paste(.libPaths(), collapse = .Platform$path.sep)
  worker_env <- c(
    DSHPC_WORKER = "1",
    DSHPC_CONFIG_FILE = config$path,
    PATH = Sys.getenv("PATH", "/usr/local/bin:/usr/bin:/bin"),
    R_LIBS = r_libs,
    MKL_SERVICE_FORCE_INTEL = "0",
    MKL_THREADING_LAYER = "GNU"
  )
  if (!is.null(setsid) && file.exists("/usr/bin/env")) {
    cmd <- "/usr/bin/env"
    args <- c("MKL_SERVICE_FORCE_INTEL=0", "MKL_THREADING_LAYER=GNU",
              "DSHPC_WORKER=1", paste0("R_LIBS=", r_libs),
              setsid, "-f", rscript, worker_script, config$path)
  } else {
    cmd <- rscript
    args <- c(worker_script, config$path)
  }
  proc <- .dshpc_with_private_umask(processx::process$new(
    command = cmd, args = args,
    stdout = log_file, stderr = log_file,
    env = worker_env,
    cleanup = FALSE, cleanup_tree = FALSE))
  tryCatch(Sys.chmod(log_file, "0660", use_umask = FALSE),
           error = function(e) NULL)
  .dshpc_with_private_umask(writeLines(as.character(proc$get_pid()), pid_file))
  tryCatch(Sys.chmod(pid_file, "0660", use_umask = FALSE),
           error = function(e) NULL)
  .dshpc_env$.worker <- proc

  # When launched through `setsid -f`, processx sees the short-lived launcher
  # PID, while the actual R worker gets a different PID. Wait briefly for the
  # worker heartbeat and rewrite worker.pid with the real daemon PID.
  actual_pid <- .wait_for_worker_pid(home, timeout_secs = 5)
  if (!is.na(actual_pid)) {
    .dshpc_with_private_umask(writeLines(as.character(actual_pid), pid_file))
    tryCatch(Sys.chmod(pid_file, "0660", use_umask = FALSE),
             error = function(e) NULL)
    message("dsHPC worker started (PID ", actual_pid, ")")
    return(invisible(actual_pid))
  }

  message("dsHPC worker start requested (launcher PID ", proc$get_pid(), ")")
  invisible(proc$get_pid())
}

#' Stop the worker daemon
#' @keywords internal
.dshpc_worker_stop <- function() {
  home <- .dshpc_home()
  pid_file <- file.path(home, "worker.pid")

  snapshot <- .worker_runtime_snapshot(home)
  pids <- unique(stats::na.omit(as.integer(snapshot$pids)))

  if (length(pids) == 0 && file.exists(pid_file)) {
    pids <- tryCatch(
      as.integer(readLines(pid_file, n = 1, warn = FALSE)),
      error = function(e) integer(0))
  }

  for (pid in pids) .terminate_pid(pid)
  .mark_workers_stopped(pids = pids, worker_ids = snapshot$worker_ids)

  if (file.exists(pid_file)) {
    unlink(pid_file)
  }
  message("dsHPC worker stopped.")
}

#' Check whether a scheduler leader still has a live process
#' @keywords internal
.leader_process_alive <- function(db, leader) {
  if (is.null(leader$holder)) return(FALSE)
  worker <- tryCatch(DBI::dbGetQuery(db,
    "SELECT node_id, pid, state, last_heartbeat
     FROM worker_nodes WHERE worker_id = ?",
    params = list(leader$holder)), error = function(e) data.frame())
  if (nrow(worker) == 0L || !identical(worker$state[1], "running")) {
    return(FALSE)
  }
  if (identical(worker$node_id[1], .scheduler_node_id())) {
    return(.pid_is_alive(as.integer(worker$pid[1])))
  }

  heartbeat <- suppressWarnings(as.POSIXct(worker$last_heartbeat[1],
    format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC"))
  if (is.na(heartbeat)) return(FALSE)
  age <- as.numeric(difftime(Sys.time(), heartbeat, units = "secs"))
  is.finite(age) && age <= .scheduler_worker_ttl_secs() * 2
}

#' Wait for a detached worker to publish its actual PID
#' @keywords internal
.wait_for_worker_pid <- function(home, timeout_secs = 5) {
  deadline <- Sys.time() + timeout_secs
  repeat {
    snapshot <- .worker_runtime_snapshot(home)
    pids <- unique(stats::na.omit(as.integer(snapshot$pids)))
    alive <- pids[vapply(pids, .pid_is_alive, logical(1))]
    if (length(alive) > 0) return(alive[1])
    if (Sys.time() >= deadline) break
    Sys.sleep(0.2)
  }
  NA_integer_
}

#' Runtime snapshot of known worker processes
#' @keywords internal
.worker_runtime_snapshot <- function(home = .dshpc_home()) {
  pids <- integer(0)
  worker_ids <- character(0)

  tryCatch({
    db <- .db_connect()
    on.exit(.db_close(db), add = TRUE)
    leader <- .scheduler_worker_leader(db)
    if (!is.null(leader)) worker_ids <- c(worker_ids, leader$holder)

    ttl <- .scheduler_worker_ttl_secs(.dshpc_settings())
    stale_cutoff <- format(Sys.time() - ttl * 2, "%Y-%m-%dT%H:%M:%OS3Z",
                           tz = "UTC")
    workers <- DBI::dbGetQuery(db,
      "SELECT worker_id, pid FROM worker_nodes
       WHERE state = 'running' AND last_heartbeat > ?",
      params = list(stale_cutoff))
    if (nrow(workers) > 0) {
      worker_ids <- c(worker_ids, workers$worker_id)
      pids <- c(pids, as.integer(workers$pid))
    }
  }, error = function(e) NULL)

  health_path <- file.path(home, "worker.health")
  if (file.exists(health_path)) {
    h <- tryCatch(jsonlite::fromJSON(readLines(health_path, warn = FALSE)),
                  error = function(e) NULL)
    if (!is.null(h)) {
      pids <- c(pids, suppressWarnings(as.integer(h$pid)))
      worker_ids <- c(worker_ids, h$worker_id %||% character(0))
    }
  }

  pid_file <- file.path(home, "worker.pid")
  if (file.exists(pid_file)) {
    pids <- c(pids, tryCatch(
      as.integer(readLines(pid_file, n = 1, warn = FALSE)),
      error = function(e) NA_integer_))
  }

  list(
    pids = unique(stats::na.omit(as.integer(pids))),
    worker_ids = unique(stats::na.omit(as.character(worker_ids)))
  )
}

#' Mark stopped workers in the scheduler catalog
#' @keywords internal
.mark_workers_stopped <- function(pids = integer(0), worker_ids = character(0)) {
  tryCatch({
    db <- .db_connect()
    on.exit(.db_close(db), add = TRUE)
    now <- format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC")

    for (pid in unique(stats::na.omit(as.integer(pids)))) {
      ids <- DBI::dbGetQuery(db,
        "SELECT worker_id FROM worker_nodes WHERE pid = ?",
        params = list(pid))$worker_id
      worker_ids <- c(worker_ids, ids)
      DBI::dbExecute(db,
        "UPDATE worker_nodes SET state = 'stopped', last_heartbeat = ?
         WHERE pid = ?",
        params = list(now, pid))
    }

    for (worker_id in unique(stats::na.omit(as.character(worker_ids)))) {
      DBI::dbExecute(db,
        "UPDATE worker_nodes SET state = 'stopped', last_heartbeat = ?
         WHERE worker_id = ?",
        params = list(now, worker_id))
      DBI::dbExecute(db,
        "DELETE FROM scheduler_locks
         WHERE name = 'worker_leader' AND holder = ?",
        params = list(worker_id))
    }
  }, error = function(e) NULL)
  invisible(TRUE)
}

#' Terminate a process reliably across native and emulated containers
#' @keywords internal
.terminate_pid <- function(pid, grace_secs = 2) {
  pid <- suppressWarnings(as.integer(pid))
  if (is.na(pid) || !.pid_is_alive(pid)) return(invisible(TRUE))

  .signal_pid(pid, signal = 15L)
  deadline <- Sys.time() + grace_secs
  while (.pid_is_alive(pid) && Sys.time() < deadline) Sys.sleep(0.1)

  if (.pid_is_alive(pid)) {
    .signal_pid(pid, signal = 9L)
    deadline <- Sys.time() + 1
    while (.pid_is_alive(pid) && Sys.time() < deadline) Sys.sleep(0.1)
  }

  invisible(!.pid_is_alive(pid))
}

#' Send a signal to a process
#' @keywords internal
.signal_pid <- function(pid, signal = 15L) {
  pid <- suppressWarnings(as.integer(pid))
  if (is.na(pid)) return(invisible(FALSE))

  kill <- Sys.which("kill")
  if (nzchar(kill)) {
    status <- tryCatch(
      .dshpc_system2(kill, c(paste0("-", as.integer(signal)), as.character(pid)),
              stdout = FALSE, stderr = FALSE),
      error = function(e) 1L)
    if (identical(as.integer(status), 0L)) return(invisible(TRUE))
  }

  tryCatch({
    tools::pskill(pid, signal = as.integer(signal))
    TRUE
  }, error = function(e) FALSE)
}

#' Write worker health file (for monitoring)
#' @keywords internal
.worker_write_health <- function() {
  home <- .dshpc_home()
  health <- list(
    pid = Sys.getpid(),
    worker_id = .dshpc_env$.worker_id %||% NA_character_,
    cell_id = .dshpc_env$.cell_id %||% NA_character_,
    leader = isTRUE(.dshpc_env$.worker_is_leader),
    config_identity = .dshpc_config_identity(),
    alive = TRUE,
    last_heartbeat = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"),
    uptime_secs = as.numeric(difftime(Sys.time(),
      .dshpc_env$.worker_started_at %||% Sys.time(), units = "secs"))
  )
  health_path <- file.path(home, "worker.health")
  .dshpc_with_private_umask(writeLines(
    jsonlite::toJSON(health, auto_unbox = TRUE, pretty = TRUE), health_path))
  tryCatch(Sys.chmod(health_path, "0660", use_umask = FALSE),
           error = function(e) NULL)
}

#' Check worker health status
#' @keywords internal
.dshpc_worker_health <- function() {
  home <- .dshpc_home(must_exist = FALSE)
  if (is.null(home)) return(list(alive = FALSE, reason = "no DSHPC_HOME"))
  db_health <- tryCatch({
    db <- .db_connect()
    on.exit(.db_close(db), add = TRUE)
    leader <- .scheduler_worker_leader(db)
    if (!is.null(leader)) {
      worker <- DBI::dbGetQuery(db,
        "SELECT worker_id, cell_id, node_id, hostname, pid, state,
                started_at, last_heartbeat, resources_json, details_json
         FROM worker_nodes WHERE worker_id = ?",
        params = list(leader$holder))
      if (nrow(worker) > 0) {
        row <- as.list(worker[1, ])
        details <- tryCatch(jsonlite::fromJSON(row$details_json), error = function(e) NULL)
        row$config_identity <- details$config_identity %||% NA_character_
        return(c(list(alive = TRUE, leader = leader), row))
      }
      return(list(alive = TRUE, leader = leader, worker_id = leader$holder))
    }
    NULL
  }, error = function(e) NULL)
  if (!is.null(db_health)) return(db_health)

  health_path <- file.path(home, "worker.health")
  if (!file.exists(health_path)) return(list(alive = FALSE, reason = "no health file"))
  tryCatch({
    h <- jsonlite::fromJSON(readLines(health_path, warn = FALSE))
    last <- as.POSIXct(h$last_heartbeat, format = "%Y-%m-%dT%H:%M:%OS", tz = "UTC")
    stale <- as.numeric(difftime(Sys.time(), last, units = "secs")) > 30
    list(alive = !stale && .pid_is_alive(h$pid), pid = h$pid,
         last_heartbeat = h$last_heartbeat, stale = stale,
         config_identity = h$config_identity %||% NA_character_)
  }, error = function(e) list(alive = FALSE, reason = e$message))
}

#' Main worker loop (runs inside the worker process)
#' @keywords internal
.worker_main <- function() {
  config <- .dshpc_load_config(required = TRUE)
  startup_identity <- config$identity
  # The dedicated worker keeps every newly created artifact owner/group-only.
  # Rock and the worker should share a Unix group when they use different UIDs.
  Sys.umask("0007")
  # Ensure DSHPC_HOME directories exist with correct permissions
  home <- .dshpc_home()
  for (subdir in c("artifacts", "publish", "staging", "runners")) {
    d <- file.path(home, subdir)
    dir.create(d, recursive = TRUE, showWarnings = FALSE)
    tryCatch(Sys.chmod(d, "0770", use_umask = FALSE),
             error = function(e) NULL)
  }
  pid_file <- file.path(home, "worker.pid")
  tryCatch(writeLines(as.character(Sys.getpid()), pid_file),
           error = function(e) NULL)

  db <- .db_connect()
  settings <- .dshpc_settings()
  gc_counter <- 0L
  resources <- .scheduler_node_budget(settings)
  .dshpc_env$.cell_id <- .scheduler_cell_id(settings)
  .dshpc_env$.worker_id <- .scheduler_worker_id(settings)
  .dshpc_env$.worker_started_at <- Sys.time()
  on.exit({
    current <- tryCatch(readLines(pid_file, n = 1, warn = FALSE),
                        error = function(e) character(0))
    if (length(current) > 0 && identical(current[1], as.character(Sys.getpid()))) {
      tryCatch(unlink(pid_file), error = function(e) NULL)
    }
    tryCatch(.scheduler_release_worker_leader(db, .dshpc_env$.worker_id),
             error = function(e) NULL)
    .db_close(db)
  })
  .worker_log("Worker started (PID ", Sys.getpid(), ", worker ",
    .dshpc_env$.worker_id, ", cell ", .dshpc_env$.cell_id, ")")

  repeat {
    if (!identical(.dshpc_config_identity(), startup_identity)) {
      .worker_log("Operator configuration changed; worker restart required.")
      break
    }
    tryCatch({
      is_leader <- .scheduler_renew_worker_leader(db, .dshpc_env$.worker_id,
        resources = resources)
      .dshpc_env$.worker_is_leader <- is_leader
      .worker_write_health()

      if (isTRUE(is_leader)) {
        .worker_reap(db)
        .worker_dispatch(db)

        gc_counter <- gc_counter + 1L
        if (gc_counter >= 100L) { .worker_gc(db); gc_counter <- 0L }
      }
    }, error = function(e) .worker_log("ERROR: ", conditionMessage(e)))
    Sys.sleep(settings$worker_poll_secs)
  }
}

.worker_invalid_durable_spec_error <- function(error) {
  inherits(error, c("dshpc_invalid_durable_spec", "dshpc_unit_unavailable"))
}

#' @keywords internal
.worker_fail_invalid_durable_spec <- function(db, job_id) {
  transaction_open <- FALSE
  failure <- tryCatch({
    DBI::dbExecute(db, "BEGIN IMMEDIATE")
    transaction_open <- TRUE
    job <- .store_get_job(db, job_id)
    if (!is.null(job) && job$state %in% c("PENDING", "RUNNING")) {
      .scheduler_release_leases(db, job_id)
      .store_update_job(db, job_id, state = "FAILED",
        error_message = "Durable job specification is invalid",
        worker_pid = NA_integer_,
        finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
      .db_log_event(db, job_id, "durable_spec_invalid")
    }
    DBI::dbExecute(db, "COMMIT")
    transaction_open <- FALSE
    NULL
  }, error = identity)
  if (!is.null(failure)) {
    if (isTRUE(transaction_open)) {
      tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e) NULL)
    }
    .worker_log("Could not terminalize invalid durable spec for ", job_id)
    return(invisible(FALSE))
  }
  invisible(TRUE)
}

#' Fail a job that cannot durably advance to its next step
#' @keywords internal
.worker_fail_advance <- function(db, job_id) {
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  tryCatch({
    .scheduler_release_leases(db, job_id)
    .store_update_job(db, job_id, state = "FAILED",
      error_message = "Job could not advance under its sealed runtime contract.",
      worker_pid = NA_integer_,
      finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
    .db_log_event(db, job_id, "advance_failed")
    DBI::dbExecute(db, "COMMIT")
    invisible(FALSE)
  }, error = function(e) {
    tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e2) NULL)
    stop(e)
  })
}

#' @keywords internal
.worker_dispatch <- function(db) {
  settings <- .dshpc_settings()
  pending <- DBI::dbGetQuery(db,
    "SELECT j.job_id
     FROM jobs j
     LEFT JOIN steps s
       ON s.job_id = j.job_id
      AND s.step_index =
        CASE
          WHEN j.step_index IS NULL OR j.step_index < 1 THEN 1
          ELSE j.step_index
        END
     WHERE j.state = 'PENDING'
     ORDER BY
       CASE WHEN s.state = 'waiting_cache' THEN 1 ELSE 0 END,
       j.priority DESC,
       j.submitted_at
     LIMIT ?",
    params = list(settings$scheduler_scan_limit))
  if (nrow(pending) == 0) return(invisible(FALSE))

  for (jid in pending$job_id) {
    spec <- NULL
    job_settings <- NULL
    decision <- NULL
    claimed <- FALSE

    DBI::dbExecute(db, "BEGIN IMMEDIATE")
    tx_error <- tryCatch({
      job <- .store_get_job(db, jid)
      if (!is.null(job) && identical(job$state, "PENDING")) {
        spec <- .store_get_spec(db, jid)
        if (is.null(spec)) .dshpc_invalid_durable_spec()
        job_settings <- .dshpc_settings_for_spec(spec,
          base_settings = settings)
        start_idx <- as.integer(job$step_index %||% 0L)
        if (!is.finite(start_idx) || is.na(start_idx) || start_idx < 1L)
          start_idx <- 1L
        if (isTRUE(as.logical(job$dag)) ||
            !.step_cache_waiting_active(db, jid, start_idx)) {
          decision <- .scheduler_can_start_job(db, jid, spec, job_settings)
          if (isTRUE(decision$ok)) {
            .scheduler_acquire_leases(db, jid, decision)
            .store_update_job(db, jid, state = "RUNNING",
              step_index = if (isTRUE(as.logical(job$dag))) 0L else start_idx,
              error_message = NA_character_,
              started_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z",
                                   tz = "UTC"))
            .db_log_event(db, jid, "started",
              list(scheduler = job_settings$scheduler,
                   memory_mb = decision$plan$memory_mb %||% 0L,
                   cpu_slots = decision$plan$cpu_slots %||% 0L,
                   gpus = decision$plan$gpus %||% 0L,
                   optional_gpus = decision$plan$optional_gpus %||% 0L,
                   assigned_gpu_devices = decision$gpu_devices %||% character(0),
                   gpu_memory_mb = decision$plan$gpu_memory_mb %||% 0L))
            claimed <- TRUE
          }
        }
      }
      NULL
    }, error = function(e) e)

    if (inherits(tx_error, "error")) {
      tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e2) NULL)
      if (.worker_invalid_durable_spec_error(tx_error)) {
        .worker_fail_invalid_durable_spec(db, jid)
      } else {
        .worker_log("Dispatch claim error for ", jid, ": ",
                    conditionMessage(tx_error))
      }
      next
    }
    DBI::dbExecute(db, "COMMIT")

    if (!isTRUE(claimed)) next

    # Run outside the scheduler transaction. Artifact processes must not inherit
    # an open SQLite write transaction; otherwise a long Python/R job can stall
    # the worker heartbeat and block other scheduler activity.
    tryCatch({
      job <- .store_get_job(db, jid)
      start_idx <- as.integer(job$step_index %||% 0L)
      if (!is.finite(start_idx) || is.na(start_idx) || start_idx < 1L)
        start_idx <- 1L
      if (isTRUE(as.logical(job$dag))) .executor_run_dag(db, jid, spec)
      else .executor_run_step(db, jid, start_idx, spec)
    }, error = function(e) {
      if (isTRUE(as.logical(.store_get_job(db, jid)$dag))) {
        .dag_record_failure(db, jid, paste("Dispatch failed:", conditionMessage(e)))
        .dag_finish_job(db, jid)
        return(invisible(FALSE))
      }
      tryCatch(.scheduler_release_leases(db, jid), error = function(e2) NULL)
      .store_update_job(db, jid, state = "FAILED",
        error_message = paste("Dispatch failed:", conditionMessage(e)),
        worker_pid = NA_integer_,
        finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
    })
  }
  invisible(TRUE)
}

#' @keywords internal
.worker_reap <- function(db) {
  .recover_deduplicated_job_clones(db)
  on.exit(.worker_advance_dags(db), add = TRUE)
  running <- DBI::dbGetQuery(db,
    "SELECT j.job_id, j.dag,
            CASE WHEN j.dag = 1 THEN s.worker_pid ELSE j.worker_pid END AS worker_pid,
            s.step_index, s.launch_owner_pid, s.attempt_id,
            s.runner, s.state AS step_state, s.started_at AS step_started_at,
            s.external_backend, s.external_id,
            s.external_status AS step_external_status
     FROM jobs j
     LEFT JOIN steps s
       ON s.job_id = j.job_id AND
         ((j.dag = 0 AND s.step_index = j.step_index) OR
          (j.dag = 1 AND s.state = 'running'))
     WHERE j.state = 'RUNNING'")
  if (nrow(running) == 0) return()

  for (i in seq_len(nrow(running))) {
    jid <- running$job_id[i]
    sidx <- as.integer(running$step_index[i])
    is_dag <- isTRUE(as.logical(running$dag[i]))
    if (is_dag && is.na(sidx)) next
    if (is_dag && !.dag_leader_allows(db)) next
    if (is_dag) .dag_retire_launch_owner(db, running$launch_owner_pid[i])
    runner_name <- running$runner[i]
    step_state <- running$step_state[i]
    external_id <- running$external_id[i]
    external_backend <- running$external_backend[i]
    previous_external_status <- running$step_external_status[i]
    load_error <- NULL
    context <- tryCatch({
      spec <- .store_get_spec(db, jid)
      if (is.null(spec)) .dshpc_invalid_durable_spec()
      list(spec = spec, settings = .dshpc_settings_for_spec(spec))
    }, error = function(e) {
      load_error <<- e
      NULL
    })
    if (!is.null(load_error)) {
      if (is_dag && .worker_invalid_durable_spec_error(load_error)) {
        .dag_record_failure(db, jid, "Durable job specification is invalid")
        # Existing local attempts still have to settle before terminalization.
        context <- list(spec = NULL, settings = .dshpc_settings())
      } else {
      if (.worker_invalid_durable_spec_error(load_error)) {
        .worker_fail_invalid_durable_spec(db, jid)
      } else {
        .worker_log("Could not read durable execution settings for ", jid,
          "; retrying")
      }
      next
      }
    }
    spec <- context$spec
    job_settings <- context$settings
    timed_out <- .worker_step_timed_out(running$step_started_at[i],
      settings = job_settings)
    step_dir <- file.path(.dshpc_home(), "artifacts", jid,
                           sprintf("step_%03d", sidx))

    if (!is.na(step_state) && identical(step_state, "done")) {
      tryCatch(.executor_advance(db, jid),
        error = function(e) {
          .worker_log("Advance recovery error for ", jid, ": ",
            conditionMessage(e))
          .worker_fail_advance(db, jid)
        })
      next
    }

    if ((is.na(external_id) || !nzchar(external_id)) &&
        (is.na(external_backend) || !nzchar(external_backend))) {
      marker <- .backend_read_external_marker(step_dir)
      if (!is.null(marker)) {
        external_backend <- marker$backend
        external_id <- marker$external_id
        .store_update_step(db, jid, sidx,
          external_backend = external_backend,
          external_id = external_id,
          external_status = marker$status %||% "submitted")
        .db_log_event(db, jid, "external_marker_recovered",
          list(step_index = sidx, backend = external_backend,
               external_id = external_id))
      }
    }

    if (!is.na(external_id) && nzchar(external_id)) {
      status <- .backend_step_status(external_backend, external_id, step_dir,
        settings = job_settings)
      if (is_dag && !.dag_reap_current(db, jid, sidx, running$attempt_id[i])) next
      cancel_requested <- identical(previous_external_status,
        "CANCEL_REQUESTED")
      if (is_dag && !cancel_requested &&
          isTRUE(as.logical(.store_get_job(db, jid)$cancel_requested)) &&
          identical(status$state, "running")) {
        cancel_requested <- isTRUE(.backend_cancel_step(external_backend,
          external_id, settings = job_settings))
        if (cancel_requested) .store_update_step(db, jid, sidx,
          external_status = "CANCEL_REQUESTED")
      }
      timeout_cancel_requested <- identical(previous_external_status,
        "TIMEOUT_CANCEL_REQUESTED")
      if ((cancel_requested || timeout_cancel_requested) &&
          .worker_backend_absence_confirms_cancel(
            external_backend, status)) {
        status <- list(state = "cancelled", external_state = "NOT_FOUND",
          exit_code = 143L)
      }
      if (identical(status$state, "running")) {
        if (cancel_requested || timeout_cancel_requested) next
        if (isTRUE(timed_out)) {
          cancelled <- .backend_cancel_step(external_backend, external_id,
            settings = job_settings)
          if (isTRUE(cancelled)) {
            .store_update_step(db, jid, sidx,
              external_status = "TIMEOUT_CANCEL_REQUESTED")
            .db_log_event(db, jid, "timeout_cancel_requested",
              list(step_index = sidx, backend = external_backend))
          } else {
            .store_update_step(db, jid, sidx,
              external_status = "TIMEOUT_CANCEL_FAILED")
            if (is.na(previous_external_status) ||
                !identical(previous_external_status,
                  "TIMEOUT_CANCEL_FAILED")) {
              .db_log_event(db, jid, "timeout_cancel_failed",
                list(step_index = sidx, backend = external_backend))
            }
          }
          next
        }
        if (!is.null(status$external_state)) {
          tryCatch(.store_update_step(db, jid, sidx,
            external_status = status$external_state), error = function(e) NULL)
        }
        next
      }
      if (cancel_requested && !identical(status$state, "succeeded")) {
        .worker_finalize_external_cancellation(db, jid, sidx,
          status$external_state %||% status$state,
          attempt_id = if (is_dag) running$attempt_id[i] else NULL)
        next
      }
      if (timeout_cancel_requested &&
          !identical(status$state, "succeeded")) {
        .worker_finalize_artifact_step(db, jid, sidx, runner_name, 124L,
          external_status = "TIMEOUT", settings = job_settings,
          attempt_id = if (is_dag) running$attempt_id[i] else NULL)
        next
      }
      exit_code <- as.integer(status$exit_code %||% 1L)
      .worker_finalize_artifact_step(db, jid, sidx, runner_name, exit_code,
        external_status = status$external_state %||% status$state,
        settings = job_settings,
        attempt_id = if (is_dag) running$attempt_id[i] else NULL)
      next
    }

    # A durable wrapper writes this only after wait(child) has completed. Do
    # not probe or signal a now-reusable child PID after acknowledged completion.
    if (is_dag && file.exists(file.path(step_dir, "exit_code"))) {
      durable_exit <- .read_exit_code(step_dir)
      if (!is.na(durable_exit)) {
        .proc_get_exit(jid, sidx)
        .worker_finalize_artifact_step(db, jid, sidx, runner_name, durable_exit,
          settings = job_settings, attempt_id = running$attempt_id[i])
        next
      }
    }

    if (is_dag && is.na(running$worker_pid[i])) {
      marker_pid <- .dag_read_pid(file.path(step_dir, "runner.pid"))
      if (!is.na(marker_pid)) {
        running$worker_pid[i] <- marker_pid
        .store_update_step(db, jid, sidx, worker_pid = marker_pid)
      } else if (.pid_is_alive(running$launch_owner_pid[i])) {
        next
      }
    }
    if (is.na(running$worker_pid[i])) {
      .worker_requeue_interrupted_step(db, jid, sidx,
        "Running job has no live worker or external backend id",
        settings = job_settings,
        attempt_id = if (is_dag) running$attempt_id[i] else NULL)
      next
    }
    pid <- as.integer(running$worker_pid[i])

    # Use processx handle if available (reliable), fall back to PID check
    still_alive <- .proc_is_alive(jid, sidx)
    if (!still_alive) still_alive <- .pid_is_alive(pid)
    if (is_dag && !.dag_reap_current(db, jid, sidx, running$attempt_id[i])) next

    if (still_alive && isTRUE(timed_out)) {
      cancelled <- if (is_dag) {
        if (.dag_terminate_step(db, jid, sidx)) "terminated" else "failed"
      } else .executor_kill(db, jid, settings = job_settings)
      if (identical(cancelled, "terminated")) {
        .worker_finalize_artifact_step(db, jid, sidx, runner_name, 124L,
          external_status = "TIMEOUT", settings = job_settings,
          attempt_id = if (is_dag) running$attempt_id[i] else NULL)
      } else {
        .store_update_step(db, jid, sidx,
          external_status = "TIMEOUT_CANCEL_FAILED")
        if (is.na(previous_external_status) ||
            !identical(previous_external_status, "TIMEOUT_CANCEL_FAILED")) {
          .db_log_event(db, jid, "timeout_cancel_failed",
            list(step_index = sidx, backend = "embedded"))
        }
      }
      next
    }

    if (!still_alive) {
      if (is_dag && !.dag_terminate_child(step_dir)) next
      # Use processx exit status if available
      proc_exit <- .proc_get_exit(jid, sidx)
      exit_code <- if (!is.na(proc_exit)) proc_exit else .read_exit_code(step_dir)
      if (is.na(exit_code)) {
        .worker_requeue_interrupted_step(db, jid, sidx,
          "Artifact process disappeared without exit_code",
          settings = job_settings,
          attempt_id = if (is_dag) running$attempt_id[i] else NULL)
      } else {
        .worker_finalize_artifact_step(db, jid, sidx, runner_name, exit_code,
          settings = job_settings,
          attempt_id = if (is_dag) running$attempt_id[i] else NULL)
      }
    }
  }
}

#' Confirm a requested Kubernetes cancellation from an explicit NotFound reply
#' @keywords internal
.worker_backend_absence_confirms_cancel <- function(backend, status) {
  identical(tolower(as.character(backend %||% "")[1]), "kubernetes") &&
    identical(status$external_state %||% "", "STATUS_UNKNOWN") &&
    is.character(status$reason) && length(status$reason) > 0L &&
    isTRUE(any(grepl("not[ -]?found", status$reason, ignore.case = TRUE)))
}

#' Mark a remotely cancelled job terminal only after backend reconciliation
#' @keywords internal
.worker_finalize_external_cancellation <- function(db, jid, sidx,
                                                   external_status,
                                                   attempt_id = NULL) {
  if (isTRUE(as.logical(.store_get_job(db, jid)$dag))) {
    .dag_fail_step(db, jid, sidx, "Cancelled", exit_code = 143L,
      external_status = external_status, retry = FALSE, attempt_id = attempt_id)
    return(invisible(TRUE))
  }
  now <- format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC")
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  tryCatch({
    .store_update_step(db, jid, sidx, state = "failed", exit_code = 143L,
      error_message = "Cancelled", finished_at = now,
      external_status = as.character(external_status %||% "CANCELLED")[1])
    .scheduler_release_leases(db, jid)
    .store_update_job(db, jid, state = "CANCELLED",
      error_message = "Cancelled", worker_pid = NA_integer_, finished_at = now)
    .db_log_event(db, jid, "external_cancelled",
      list(step_index = sidx,
        external_status = external_status %||% "CANCELLED"))
    DBI::dbExecute(db, "COMMIT")
  }, error = function(e) {
    tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e2) NULL)
    .worker_log("Cancellation reconciliation error for ", jid, ": ",
      conditionMessage(e))
  })
  invisible(TRUE)
}

#' Test whether one running step exceeded the configured execution deadline
#' @keywords internal
.worker_step_timed_out <- function(started_at,
                                   settings = .dshpc_settings()) {
  timeout <- suppressWarnings(as.numeric(
    settings$default_timeout_secs %||% NA_real_))[1]
  if (!is.finite(timeout) || timeout <= 0 || is.null(started_at) ||
      length(started_at) == 0L || is.na(started_at[1]) ||
      !nzchar(as.character(started_at[1]))) return(FALSE)
  started <- suppressWarnings(as.POSIXct(as.character(started_at[1]),
    format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC"))
  if (is.na(started)) return(FALSE)
  isTRUE(as.numeric(difftime(Sys.time(), started, units = "secs")) > timeout)
}

#' Requeue or fail a running step whose process disappeared
#' @keywords internal
.worker_requeue_interrupted_step <- function(db, jid, sidx, reason,
                                             settings = .dshpc_settings(),
                                             attempt_id = NULL) {
  if (isTRUE(as.logical(.store_get_job(db, jid)$dag))) {
    .dag_fail_step(db, jid, sidx, reason, settings = settings,
      attempt_id = attempt_id)
    return(invisible(TRUE))
  }
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  tryCatch({
    job <- .store_get_job(db, jid)
    retries <- as.integer(job$retry_count %||% 0L)
    now <- format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC")

    .store_update_step(db, jid, sidx, state = "failed",
      error_message = reason, finished_at = now)
    .scheduler_release_leases(db, jid)

    if (retries < settings$max_retries) {
      .store_update_job(db, jid, state = "PENDING",
        step_index = sidx, retry_count = retries + 1L,
        error_message = paste("Retry pending after step", sidx,
          "was interrupted"),
        worker_pid = NA_integer_)
      .db_log_event(db, jid, "requeued",
        list(step_index = sidx, reason = reason,
             retry_count = retries + 1L))
    } else {
      .store_update_job(db, jid, state = "FAILED",
        error_message = reason, worker_pid = NA_integer_,
        finished_at = now)
      .db_log_event(db, jid, "failed",
        list(step_index = sidx, reason = reason))
    }
    DBI::dbExecute(db, "COMMIT")
  }, error = function(e) {
    tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e2) NULL)
    .worker_log("Recovery error for ", jid, " step ", sidx, ": ",
      conditionMessage(e))
  })
}

#' @keywords internal
.worker_finalize_artifact_step <- function(db, jid, sidx, runner_name,
                                           exit_code,
                                           external_status = NULL,
                                           settings = .dshpc_settings(),
                                           attempt_id = NULL) {
  state <- DBI::dbGetQuery(db, "SELECT state FROM steps WHERE job_id = ? AND step_index = ?",
    params = list(jid, as.integer(sidx)))
  if (nrow(state) != 1L || state$state[[1L]] %in% c("done", "failed"))
    return(invisible(FALSE))
  is_dag <- isTRUE(as.logical(.store_get_job(db, jid)$dag))
  if (is_dag && !is.null(attempt_id) &&
      !.dag_reap_current(db, jid, sidx, attempt_id)) return(invisible(FALSE))
  output_validation_failed <- FALSE
  delegated_receipt <- NULL
  contracts <- list()
  if (identical(as.integer(exit_code), 0L)) {
    output_ref <- file.path("artifacts", jid, sprintf("step_%03d", sidx), "output")
    out_dir <- file.path(.dshpc_home(), output_ref)
    valid <- tryCatch({
      row <- DBI::dbGetQuery(db, "SELECT external_backend FROM steps WHERE job_id = ? AND step_index = ?",
        params = list(jid, as.integer(sidx)))
      if (nrow(row) && !is.na(row$external_backend[[1L]]) && nzchar(row$external_backend[[1L]])) {
        delegated_receipt <- .dshpc_verify_delegated_result(db, jid, sidx,
          dirname(out_dir), attempt_id = attempt_id, settings = settings)
        out_dir <- delegated_receipt$output_dir
        output_ref <- substring(out_dir, nchar(.dshpc_home()) + 2L)
      }
      .dshpc_validate_job_artifact_path(out_dir, jid, check_tree = TRUE)
      .dshpc_assert_artifact_budget(out_dir, "output")
      runner_config <- .load_runner_config(runner_name)
      if (is.null(runner_config)) stop("Runner contract is unavailable.")
      .dshpc_assert_runtime_identity(.store_get_spec(db, jid),
        runner_overrides = stats::setNames(list(runner_config), runner_name))
      contracts <- .dshpc_validate_output_contract(out_dir, runner_config)
      if (identical(runner_config$protocol, "request_v1")) {
        actual <- list.files(out_dir, all.files = TRUE, no.. = TRUE,
          full.names = TRUE, recursive = TRUE)
        declared <- vapply(contracts, `[[`, character(1), "path")
        if (length(setdiff(actual, declared))) stop("Runner produced an undeclared output.")
      }
      TRUE
    }, error = function(e) FALSE)
    if (!isTRUE(valid)) {
      exit_code <- 1L
      output_validation_failed <- TRUE
    }
  }
  if (is_dag && !identical(as.integer(exit_code), 0L)) {
    .scheduler_record_runner_failure(db, runner_name, exit_code,
      reason = "artifact_step_failed", settings = settings)
    .dag_fail_step(db, jid, sidx,
      if (output_validation_failed) "Artifact output failed validation"
      else paste("Step", sidx, "failed (exit", exit_code, ")"),
      exit_code = exit_code, external_status = external_status,
      settings = settings, attempt_id = attempt_id)
    return(invisible(TRUE))
  }
  advance_after_commit <- FALSE
  committed <- FALSE
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  tryCatch({
    if (is_dag && !is.null(attempt_id) &&
        !.dag_reap_current(db, jid, sidx, attempt_id)) {
      DBI::dbExecute(db, "COMMIT")
      return(invisible(FALSE))
    }
    if (identical(as.integer(exit_code), 0L)) {
      if (!is.null(delegated_receipt))
        .dshpc_accept_delegated_result(db, jid, sidx, delegated_receipt)
      out_dir <- .dshpc_resolve_job_artifact_ref(output_ref, jid, check_tree = TRUE)
      if (length(contracts)) {
        for (name in names(contracts)) {
          item <- contracts[[name]]
          .db_register_output(db, jid, sidx, name, "artifact_file", item$path,
            item$size_bytes, safe_for_client = FALSE)
        }
      } else if (dir.exists(out_dir)) {
        files <- list.files(out_dir, all.files = TRUE, no.. = TRUE, full.names = TRUE)
        for (f in files) {
          .db_register_output(db, jid, sidx, basename(f), "artifact_file", f,
            file.info(f)$size, safe_for_client = FALSE)
        }
      }
      updates <- list(state = "done", exit_code = 0L,
        output_ref = output_ref,
        finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
      if (!is.null(external_status)) updates$external_status <- external_status
      do.call(.store_update_step, c(list(db, jid, sidx), updates))
      if (is_dag) {
        .store_update_step(db, jid, sidx, worker_pid = NA_integer_)
        .scheduler_release_step_lease(db, jid, sidx)
      }
      .store_update_job(db, jid, worker_pid = NA_integer_)
      .db_log_event(db, jid, "step_done", list(step_index = sidx))
      advance_after_commit <- TRUE
    } else {
      job <- .store_get_job(db, jid)
      retries <- as.integer(job$retry_count %||% 0L)
      failure_reason <- if (isTRUE(output_validation_failed)) {
        "artifact_output_validation_failed"
      } else {
        "artifact_step_failed"
      }
      .scheduler_record_runner_failure(db, runner_name, exit_code,
        reason = failure_reason, settings = settings)
      updates <- list(state = "failed",
        exit_code = as.integer(exit_code),
        error_message = if (isTRUE(output_validation_failed)) {
          "Artifact output failed validation"
        } else paste("Exit:", exit_code),
        finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
      if (!is.null(external_status)) updates$external_status <- external_status
      do.call(.store_update_step, c(list(db, jid, sidx), updates))
      .scheduler_release_leases(db, jid)
      if (retries < settings$max_retries) {
        .store_update_job(db, jid, state = "PENDING",
          step_index = sidx, retry_count = retries + 1L,
          error_message = paste("Retry pending after step", sidx,
            "failed (exit", exit_code, ")"),
          worker_pid = NA_integer_)
        .db_log_event(db, jid, "requeued",
          list(step_index = sidx, exit_code = as.integer(exit_code),
               retry_count = retries + 1L))
      } else {
        .store_update_job(db, jid, state = "FAILED",
          error_message = if (isTRUE(output_validation_failed)) {
            paste("Step", sidx, "produced an invalid artifact tree")
          } else paste("Step", sidx, "failed (exit", exit_code, ")"),
          worker_pid = NA_integer_,
          finished_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
      }
    }
    DBI::dbExecute(db, "COMMIT")
    committed <- TRUE
  }, error = function(e) {
    tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e2) NULL)
    .worker_log("Reap error for ", jid, " step ", sidx, ": ",
      conditionMessage(e))
  })
  if (isTRUE(committed) && !is.null(delegated_receipt))
    tryCatch(.dshpc_delegation_committed(delegated_receipt, settings), error = function(e) NULL)
  if (isTRUE(committed) && isTRUE(advance_after_commit)) {
    tryCatch(.executor_advance(db, jid),
      error = function(e) {
        .worker_log("Advance error for ", jid, ": ", conditionMessage(e))
        .worker_fail_advance(db, jid)
      })
  }
}

#' @keywords internal
.read_exit_code <- function(step_dir) {
  # 1. Explicit exit code file (written by well-behaved runners)
  ef <- file.path(step_dir, "exit_code")
  if (file.exists(ef)) {
    code <- tryCatch(as.integer(readLines(ef, n = 1, warn = FALSE)),
                      error = function(e) NA_integer_)
    if (!is.na(code)) return(code)
  }

  # 2. Compatibility for legacy jobs launched before dsHPC wrote durable
  # exit_code files. New wrappers must write exit_code; output files alone are
  # not enough to prove success after a crash.
  output_dir <- file.path(step_dir, "output")
  run_script <- file.path(step_dir, "run.sh")
  legacy_launcher <- !file.exists(run_script)
  if (!legacy_launcher) {
    lines <- tryCatch(readLines(run_script, warn = FALSE),
                      error = function(e) character(0))
    legacy_launcher <- !any(grepl("exit_code", lines, fixed = TRUE))
  }
  if (legacy_launcher && dir.exists(output_dir) &&
      length(list.files(output_dir)) > 0) return(0L)

  # 3. Check stderr for real errors (not just warnings)
  stderr_path <- file.path(step_dir, "stderr.log")
  if (file.exists(stderr_path)) {
    stderr_lines <- readLines(stderr_path, warn = FALSE)
    # Only count as error if stderr contains ERROR/Traceback/Exception
    has_error <- any(grepl("ERROR|Traceback|Exception|FATAL|panic",
                            stderr_lines, ignore.case = FALSE))
    if (has_error) return(1L)
  }

  NA_integer_
}

#' @keywords internal
.worker_gc <- function(db) {
  settings <- .dshpc_settings()
  cutoff <- format(Sys.time() - settings$job_expiry_hours * 3600,
                   "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC")
  # Serialise the protection snapshot and database deletion with output
  # publication. Artifacts are removed only after the database commit.
  expired_ids <- .tracking_write(db, function() {
    # A process may stop after reserving an implicit root but before the atomic
    # job attachment. Such roots are hidden and safe to expire after retention.
    DBI::dbExecute(db,
      "DELETE FROM tracking_roots
        WHERE lifecycle = 'CREATING' AND created_at < ?
          AND NOT EXISTS (SELECT 1 FROM tracking_jobs tj
            WHERE tj.tracking_id = tracking_roots.tracking_id)
          AND NOT EXISTS (SELECT 1 FROM tracking_outputs out
            WHERE out.tracking_id = tracking_roots.tracking_id)",
      params = list(cutoff))

    # Preserve terminal tracking metadata even when a failed execution is old
    # enough for its private job row and artifacts to be collected.
    .tracking_reconcile_implicit(db)
    .tracking_reconcile_primary(db)
    DBI::dbExecute(db,
      "UPDATE tracking_roots
          SET lifecycle = 'SEALED', success = 0, finished_at = ?
        WHERE lifecycle = 'OPEN' AND implicit = 0
          AND execution_mode = 'primary'
          AND EXISTS(SELECT 1 FROM tracking_jobs tj
            WHERE tj.tracking_id = tracking_roots.tracking_id
              AND tj.role = 'primary')
          AND NOT EXISTS(SELECT 1 FROM tracking_jobs tj JOIN jobs j
            ON j.job_id = tj.job_id
            WHERE tj.tracking_id = tracking_roots.tracking_id
              AND tj.role = 'primary'
              AND (j.state NOT IN ('FINISHED','PUBLISHED','FAILED','CANCELLED')
                OR j.finished_at IS NULL OR j.finished_at >= ?))",
      params = list(format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"),
        cutoff))
    expired <- DBI::dbGetQuery(db,
      "SELECT job_id FROM jobs
       WHERE state IN ('FINISHED','PUBLISHED','FAILED','CANCELLED')
         AND finished_at IS NOT NULL AND finished_at < ?",
      params = list(cutoff))
    if (nrow(expired) > 0L) {
      # Retain only executions that still back catalogue knowledge.
      protected <- DBI::dbGetQuery(db,
        "SELECT source_job_id AS job_id FROM tracking_outputs
           WHERE source_job_id IS NOT NULL
         UNION
         SELECT tj.job_id FROM tracking_jobs tj
           JOIN tracking_roots tr ON tr.tracking_id = tj.tracking_id
           JOIN jobs j ON j.job_id = tj.job_id
          WHERE tj.role = 'primary' AND tr.implicit = 1
            AND j.state IN ('FINISHED','PUBLISHED')
            AND EXISTS(SELECT 1 FROM outputs o WHERE o.job_id = j.job_id
              AND o.reuse_class IN ('server_reusable','client_safe'))")$job_id
      expired <- expired[!expired$job_id %in% protected, , drop = FALSE]
    }
    for (jid in expired$job_id) {
      DBI::dbExecute(db, "DELETE FROM tracking_outputs WHERE source_job_id = ?",
        params = list(jid))
      DBI::dbExecute(db, "DELETE FROM tracking_jobs WHERE job_id = ?",
        params = list(jid))
      DBI::dbExecute(db, "DELETE FROM outputs WHERE job_id = ?",
        params = list(jid))
      DBI::dbExecute(db, "DELETE FROM events WHERE job_id = ?",
        params = list(jid))
      DBI::dbExecute(db, "DELETE FROM resource_leases WHERE job_id = ?",
        params = list(jid))
      DBI::dbExecute(db, "DELETE FROM steps WHERE job_id = ?",
        params = list(jid))
      DBI::dbExecute(db, "DELETE FROM jobs WHERE job_id = ?",
        params = list(jid))
    }
    expired$job_id
  })
  for (jid in expired_ids) {
    ad <- file.path(.dshpc_home(), "artifacts", jid)
    if (dir.exists(ad)) unlink(ad, recursive = TRUE)
  }
  if (length(expired_ids) > 0L) {
    .worker_log("GC removed ", length(expired_ids), " jobs")
  }

  # Expire jobs stuck in PENDING too long
  pending_cutoff <- format(
    Sys.time() - settings$pending_timeout_hours * 3600,
    "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC")
  stale_pending <- DBI::dbExecute(db,
    "UPDATE jobs SET state = 'FAILED',
     error_message = 'Pending timeout exceeded',
     finished_at = ?
     WHERE state = 'PENDING' AND submitted_at < ?",
    params = list(
      format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"),
      pending_cutoff))
  if (stale_pending > 0)
    .worker_log("Expired ", stale_pending, " stale PENDING jobs")

}

#' @keywords internal
.worker_log <- function(...) {
  message("[", format(Sys.time(), "%Y-%m-%d %H:%M:%S"), "] ", paste0(...))
}
