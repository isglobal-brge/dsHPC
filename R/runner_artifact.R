# Module: Artifact-Plane Runners
# Async artifact subprocesses. Worker reaps on next poll.

# Global registry of processx handles so the worker can use proc$get_exit_status()
# instead of PID-based checking (which fails on Rosetta/cross-arch emulation).
.proc_registry <- new.env(parent = emptyenv())

#' @keywords internal
.run_artifact_step <- function(db, job_id, step_index, step, step_dir, input_dir,
                               settings = .dshpc_settings(), attempt_id = NULL) {
  .dshpc_assert_delegation_policy(.store_get_spec(db, job_id), settings)
  prepared <- .prepare_artifact_command(db, job_id, step_index, step, step_dir, input_dir)
  backend <- .executor_backend_name(settings)
  if (!identical(backend, "embedded")) {
    if (!is.null(attempt_id) && !.dag_attempt_current(db, job_id,
        step_index, attempt_id)) {
      return(.dag_abandon_launch(db, job_id, step_index, attempt_id))
    }
    .backend_submit_artifact_step(db, job_id, step_index, step, step_dir,
      input_dir, prepared = prepared, settings = settings)
    return(invisible(TRUE))
  }

  # Embedded containers use the same command builder as external units.
  if (!is.null(.backend_runner_container(prepared$runner_config, settings))) {
    script <- file.path(step_dir, "run_step.sh")
    prepared$script_path <- script
    local_settings <- settings
    local_settings$backend_path_mappings <- NULL
    prepared <- .backend_map_prepared(prepared, local_settings)
    .backend_write_step_script(script, prepared, local_settings)
    prepared$command <- "/bin/sh"
    prepared$args <- script
  }
  pid <- .launch_artifact_process(prepared, step_dir,
    db = db, job_id = job_id, step_index = step_index, attempt_id = attempt_id)
  if (is.null(attempt_id)) .store_update_job(db, job_id, worker_pid = pid)
  .db_log_event(db, job_id, "artifact_started",
    list(step_index = step_index, runner = step$runner, pid = pid,
         backend = "embedded"))
}

#' Launch an embedded artifact process with explicit PID and exit-code files
#' @keywords internal
.launch_artifact_process <- function(prepared, step_dir, db = NULL,
                                      job_id = NULL, step_index = NULL,
                                      attempt_id = NULL) {
  if (!identical(.Platform$OS.type, "unix")) {
    if (!is.null(attempt_id)) {
      stop("Embedded DAG artifact execution requires a Unix worker.",
        call. = FALSE)
    }
    proc <- processx::process$new(
      command = prepared$command, args = prepared$args,
      stdout = "/dev/null",
      stderr = "/dev/null",
      env = prepared$env_vars, cleanup = TRUE, cleanup_tree = TRUE)
    return(proc$get_pid())
  }

  script <- file.path(step_dir, "run.sh")
  command <- paste(c(shQuote(prepared$command),
                     shQuote(prepared$args)), collapse = " ")
  exit_file <- shQuote(file.path(step_dir, "exit_code"))
  exit_tmp <- shQuote(file.path(step_dir, "exit_code.tmp"))
  child_pid_file <- shQuote(file.path(step_dir, "child.pid"))
  stdout_file <- shQuote("/dev/null")
  stderr_file <- shQuote("/dev/null")
  env_vars <- prepared$env_vars
  env_lines <- character(0)
  if (length(env_vars) > 0) {
    env_lines <- vapply(names(env_vars), function(nm) {
      if (!nzchar(nm) || identical(env_vars[[nm]], "current")) return("")
      paste0("export ", nm, "=", shQuote(as.character(env_vars[[nm]])))
    }, character(1))
    env_lines <- env_lines[nzchar(env_lines)]
  }

  lines <- c(
    "#!/bin/sh",
    "umask 007",
    "set +e",
    if (!is.null(attempt_id)) c(
      paste0("printf '%s\\n' \"$$\" > ", shQuote(file.path(step_dir, "runner.pid.tmp"))),
      paste("mv", shQuote(file.path(step_dir, "runner.pid.tmp")),
        shQuote(file.path(step_dir, "runner.pid"))),
      "IFS= read -r launch_token || exit 125",
      paste0("[ \"$launch_token\" = ", shQuote(attempt_id), " ] || exit 125"),
      "exec 0</dev/null"),
    env_lines,
    sprintf("cd %s || exit 1", shQuote(step_dir)),
    sprintf("mkdir -p %s", shQuote(prepared$output_dir)),
    "child=\"\"",
    "write_exit_code() {",
    paste0("  printf '%s\\n' \"$1\" > ", exit_tmp),
    paste0("  mv ", exit_tmp, " ", exit_file),
    "}",
    "term_child() {",
    "  if [ -n \"$child\" ] && kill -0 \"$child\" 2>/dev/null; then",
    "    kill -TERM \"$child\" 2>/dev/null || true",
    "    sleep 2",
    "    kill -KILL \"$child\" 2>/dev/null || true",
    "  fi",
    "  write_exit_code 143",
    "  exit 143",
    "}",
    "trap term_child TERM INT",
    paste0(command, " > ", stdout_file, " 2> ", stderr_file, " &"),
    "child=$!",
    paste0("printf '%s\\n' \"$child\" > ", child_pid_file),
    "wait \"$child\"",
    "code=$?",
    "write_exit_code \"$code\"",
    "exit \"$code\""
  )
  .dshpc_with_private_umask(writeLines(lines, script))
  Sys.chmod(script, "0770", use_umask = FALSE)

  env_command <- Sys.which("env")
  nohup_command <- Sys.which("nohup")
  if (!nzchar(env_command) || !nzchar(nohup_command)) {
    stop("A clean artifact runner environment is unavailable.", call. = FALSE)
  }
  if (!is.null(attempt_id)) {
    if (!.dag_attempt_current(db, job_id, step_index, attempt_id)) {
      .dag_abandon_launch(db, job_id, step_index, attempt_id)
      return(NA_integer_)
    }
    proc <- .dshpc_with_private_umask(processx::process$new(
      command = nohup_command, args = c("/bin/sh", script),
      stdin = "|", stdout = "/dev/null", stderr = "/dev/null",
      env = env_vars, cleanup = FALSE, cleanup_tree = FALSE))
    released <- FALSE
    on.exit(if (!released) proc$kill(), add = TRUE)
    DBI::dbExecute(db, "BEGIN IMMEDIATE")
    tryCatch({
      if (!.dag_attempt_current(db, job_id, step_index, attempt_id)) {
        stop("DAG launch claim is no longer current.", call. = FALSE)
      }
      .store_update_step(db, job_id, step_index, worker_pid = proc$get_pid())
      DBI::dbExecute(db, "COMMIT")
    }, error = function(e) {
      tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e2) NULL)
      stop(e)
    })
    .proc_registry[[paste0(job_id, "_", step_index)]] <- proc
    proc$write_input(paste0(attempt_id, "\n"))
    processx::processx_conn_close(proc$get_input_connection())
    released <- TRUE
    return(proc$get_pid())
  }
  proc <- .dshpc_with_private_umask(processx::process$new(
    command = nohup_command, args = c("/bin/sh", script),
    stdout = "/dev/null", stderr = "/dev/null", env = env_vars,
    cleanup = FALSE, cleanup_tree = FALSE))
  if (!is.null(job_id) && !is.null(step_index))
    .proc_registry[[paste0(job_id, "_", step_index)]] <- proc
  proc$get_pid()
}

#' Build the minimal environment inherited by an artifact runner
#' @noRd
.artifact_runner_environment <- function(job_id, step_dir) {
  .dshpc_validate_job_artifact_path(step_dir, job_id, check_tree = TRUE)
  runtime_root <- file.path(step_dir, "runtime")
  runtime_dirs <- file.path(runtime_root, c("home", "tmp"))
  if (any(.dshpc_path_is_symlink(c(runtime_root, runtime_dirs)))) {
    stop("Artifact runner runtime storage is unavailable.", call. = FALSE)
  }
  for (path in c(runtime_root, runtime_dirs)) {
    .dshpc_with_private_umask(dir.create(path, recursive = TRUE,
      showWarnings = FALSE, mode = "0770"))
    if (!dir.exists(path) || .dshpc_path_is_symlink(path)) {
      stop("Artifact runner runtime storage is unavailable.", call. = FALSE)
    }
    .dshpc_validate_job_artifact_path(path, job_id, check_tree = TRUE)
    tryCatch(Sys.chmod(path, "0770", use_umask = FALSE),
      error = function(e) NULL)
  }

  path <- Sys.getenv("PATH", unset = "/usr/local/bin:/usr/bin:/bin")
  if (!nzchar(path)) path <- "/usr/local/bin:/usr/bin:/bin"
  env <- c(
    PATH = path,
    HOME = runtime_dirs[[1L]],
    TMPDIR = runtime_dirs[[2L]],
    TMP = runtime_dirs[[2L]],
    TEMP = runtime_dirs[[2L]])
  for (name in c("LANG", "LC_ALL", "LC_CTYPE", "TZ")) {
    value <- Sys.getenv(name, unset = "")
    if (nzchar(value)) env[[name]] <- value
  }
  env
}

#' Prepare an allowlisted artifact runner command for an executor backend.
#' @keywords internal
.prepare_artifact_command <- function(db, job_id, step_index, step, step_dir, input_dir) {
  .dshpc_check_disk_budget()
  .dshpc_assert_artifact_budget(input_dir, "input")
  runner_name <- step$runner
  runner_config <- .load_runner_config(runner_name)
  if (is.null(runner_config)) stop("Runner '", runner_name, "' not found.", call. = FALSE)
  job_spec <- .store_get_spec(db, job_id)
  if (is.null(job_spec)) {
    stop("Durable job specification is unavailable.", call. = FALSE)
  }
  .dshpc_pipeline_assert_backend(runner_config, .dshpc_settings_for_spec(job_spec))
  .dshpc_assert_runtime_identity(job_spec,
    runner_overrides = stats::setNames(list(runner_config), runner_name))
  .validate_runner_params(step, runner_config, step_index)
  registered_by <- runner_config$registered_by %||% NULL
  if (!is.null(registered_by) && !identical(registered_by, "dsHPC")) {
    job <- .store_get_job(db, job_id)
    if (is.null(job) ||
        !.dshpc_label_matches_package(job$label, registered_by)) {
      stop("Runner '", runner_name,
        "' is not registered for this job label.", call. = FALSE)
    }
  }

  raw_command <- runner_config$command %||% "python"
  command <- raw_command
  if (identical(command, "python")) {
    py <- .resolve_python_env(runner_config)
    command <- py$python
  }

  request_dir <- file.path(step_dir, "input")
  .dshpc_with_private_umask(dir.create(request_dir, recursive = TRUE,
    showWarnings = FALSE, mode = "0770"))
  .dshpc_validate_job_artifact_path(request_dir, job_id, check_tree = TRUE)
  request_file <- NULL
  if (identical(runner_config$protocol, "request_v1")) {
    # The request and admitted inputs are immutable from the runner's view.
    # DAG outputs are copied by the SDK helper where a file contract is declared.
    source_dir <- input_dir
    if (!is.null(source_dir) && !identical(source_dir, request_dir)) {
      for (nm in names(runner_config$inputs %||% list())) {
        relative <- runner_config$inputs[[nm]]$file
        if (!is.null(relative)) {
          candidate <- file.path(source_dir, relative)
          if (file.exists(candidate)) {
            .dshpc_validate_job_artifact_path(candidate, job_id, check_tree = TRUE)
            target <- file.path(request_dir, relative)
            .dshpc_with_private_umask(dir.create(dirname(target), recursive = TRUE,
              showWarnings = FALSE, mode = "0770"))
            if (!file.copy(candidate, target, overwrite = FALSE))
              stop("Unable to stage a declared runner input.", call. = FALSE)
          }
        }
      }
    }
    input_dir <- request_dir
    request <- .dshpc_prepare_runner_request(step, runner_config, input_dir)
    request_settings <- .dshpc_settings_for_spec(job_spec)
    if (!identical(.executor_backend_name(request_settings), "embedded")) {
      for (name in names(request$inputs))
        request$inputs[[name]]$path <- .backend_map_path(request$inputs[[name]]$path,
          "local_to_backend", request_settings)
    }
    request_file <- file.path(request_dir, "request.json")
    .dshpc_with_private_umask(writeLines(jsonlite::toJSON(request,
      auto_unbox = TRUE, null = "null", digits = NA), request_file, useBytes = TRUE))
  }
  .dshpc_stage_pipeline_bundle(runner_config, request_dir)
  # Package runner resources are copied individually into the admitted RO tree.
  resource_dir <- system.file("runners", package = "dsHPC")
  templates <- as.character(runner_config$args_template %||% character())
  resources <- templates[startsWith(templates, "{runner_dir}/")]
  if (length(resources)) {
    target_dir <- file.path(request_dir, ".runner")
    .dshpc_with_private_umask(dir.create(target_dir, showWarnings = FALSE, mode = "0770"))
    for (resource in resources) {
      relative <- substring(resource, nchar("{runner_dir}/") + 1L)
      if (!grepl("^[A-Za-z0-9_.-]+$", relative) || grepl("..", relative, fixed = TRUE))
        stop("Runner resource must be a single installed file.", call. = FALSE)
      source <- file.path(resource_dir, relative)
      if (!file.exists(source) || .dshpc_path_is_symlink(source) ||
          !file.copy(source, file.path(target_dir, relative), overwrite = TRUE))
        stop("Installed runner resource is unavailable.", call. = FALSE)
    }
    resource_dir <- target_dir
  }
  .dshpc_assert_artifact_budget(request_dir, "input")
  args <- .build_runner_args(runner_config, step, step_dir, input_dir,
    request_file = request_file, runner_dir = resource_dir)
  output_dir <- file.path(step_dir, "output")

  # Runners start from a small explicit environment. HOME and temporary files
  # remain inside the job tree; arbitrary Rock/worker variables are not
  # inherited. R's LD_LIBRARY_PATH is cleared because it conflicts with some
  # Python native libraries (notably pyarrow's libarrow).
  env_vars <- c(
    .artifact_runner_environment(job_id, step_dir),
    LD_LIBRARY_PATH = "",
    DSHPC_STEP_DIR = step_dir,
    DSHPC_OUTPUT_DIR = output_dir,
    DSHPC_JOB_ID = job_id,
    DSHPC_STEP_INDEX = as.character(step_index),
    # MKL workaround for amd64-on-arm64 Rosetta emulation. Harmless on other
    # platforms. (Without these, Intel oneMKL refuses to load libtorch_cpu.so.)
    MKL_SERVICE_FORCE_INTEL = "0",
    MKL_THREADING_LAYER = "GNU")
  if (!is.null(input_dir))
    env_vars <- c(env_vars, DSHPC_INPUT_DIR = input_dir)
  inputs_json <- if (!is.null(input_dir)) file.path(input_dir, "inputs.json") else ""
  if (nzchar(inputs_json) && file.exists(inputs_json))
    env_vars <- c(env_vars, DSHPC_INPUTS_JSON = inputs_json)
  gpu_devices <- .scheduler_job_gpu_devices(db, job_id,
    step_index = if (!is.null(job_spec$dag_compiled)) step_index else NULL)
  if (length(gpu_devices) > 0) {
    gpu_csv <- paste(gpu_devices, collapse = ",")
    env_vars <- c(env_vars,
      CUDA_VISIBLE_DEVICES = gpu_csv,
      NVIDIA_VISIBLE_DEVICES = gpu_csv,
      DSHPC_GPU_DEVICES = gpu_csv)
  }
  # Runner-declared env vars from the YAML config (e.g. MKL workarounds for
  # torch under Rosetta emulation). Anything in runner_config$env is merged in.
  if (!is.null(runner_config$env) && is.list(runner_config$env)) {
    for (nm in names(runner_config$env)) {
      if (!nzchar(nm)) next
      if (!nm %in% .DSHPC_RUNNER_ENV_ALLOWLIST) {
        stop("Runner env variable '", nm, "' is not an allowed runtime setting.", call. = FALSE)
      }
      v <- as.character(runner_config$env[[nm]])
      names(v) <- nm
      env_vars <- c(env_vars, v)
    }
  }

  # Make overrides deterministic and keep one value per variable. Reserved
  # runtime names cannot reach this point from runner configuration.
  named <- !is.na(names(env_vars)) & nzchar(names(env_vars))
  env_vars <- env_vars[named]
  env_vars <- env_vars[!duplicated(names(env_vars), fromLast = TRUE)]

  # Diagnostic metadata contains no argument or environment values. Raw runner
  # stdout/stderr are discarded because approved code can echo sensitive input.
  .dshpc_with_private_umask(writeLines(c(
    paste0("runner=", runner_name), paste0("argument_count=", length(args)),
    paste0("environment_names=", paste(names(env_vars), collapse = ","))),
    file.path(step_dir, "env.log")))
  list(command = command, raw_command = raw_command, args = args,
       env_vars = env_vars, step = step, input_dir = input_dir,
       request_dir = request_dir, request_file = request_file, runner_dir = resource_dir,
       step_dir = step_dir, output_dir = output_dir, runner_config = runner_config)
}

#' Check if a job's artifact step is still running via processx handle
#' @keywords internal
.proc_is_alive <- function(job_id, step_index) {
  key <- paste0(job_id, "_", step_index)
  proc <- .proc_registry[[key]]
  if (is.null(proc)) return(FALSE)  # No handle = assume dead
  alive <- tryCatch(proc$is_alive(), error = function(e) FALSE)
  if (!isTRUE(alive)) return(FALSE)

  # Under cross-arch emulation (Rosetta/qemu), processx can occasionally keep a
  # stale live handle after the child has exited. The PID check is authoritative
  # in Linux containers and prevents jobs from staying RUNNING forever.
  pid <- tryCatch(proc$get_pid(), error = function(e) NA_integer_)
  if (!.pid_is_alive(pid)) return(FALSE)
  TRUE
}

#' Get exit status from processx handle, clean up registry
#' @keywords internal
.proc_get_exit <- function(job_id, step_index) {
  key <- paste0(job_id, "_", step_index)
  proc <- .proc_registry[[key]]
  if (is.null(proc)) return(NA_integer_)
  status <- proc$get_exit_status()
  # Clean up handle
  rm(list = key, envir = .proc_registry)
  if (length(status) == 1L) status else NA_integer_
}

#' @keywords internal
.resolve_python_env <- function(runner_config) {
  # If runner specifies an explicit python path, use it
  if (!is.null(runner_config$python)) {
    if (file.exists(runner_config$python))
      return(list(python = runner_config$python))
  }

  # System python fallback
  py <- Sys.which("python3")
  if (!nzchar(py)) py <- Sys.which("python")
  if (!nzchar(py)) py <- "python3"
  list(python = py)
}

#' @keywords internal
.build_runner_args <- function(runner_config, step, step_dir, input_dir,
                               request_file = NULL, runner_dir = NULL) {
  tmpl <- runner_config$args_template
  if (is.null(tmpl)) return(character(0))
  in_dir <- input_dir %||% step_dir
  out_dir <- file.path(step_dir, "output")
  vapply(tmpl, function(a) {
    a <- gsub("{request_file}", request_file %||% file.path(step_dir, "input", "request.json"), a, fixed = TRUE)
    a <- gsub("{runner_dir}", runner_dir %||% system.file("runners", package = "dsHPC"), a, fixed = TRUE)
    a <- gsub("{input_dir}", in_dir, a, fixed = TRUE)
    a <- gsub("{output_dir}", out_dir, a, fixed = TRUE)
    a <- gsub("{step_dir}", step_dir, a, fixed = TRUE)
    if (!identical(runner_config$protocol, "request_v1") && !is.null(step$config)) {
      for (nm in names(step$config)) {
        val <- step$config[[nm]]
        if (is.null(val) || is.list(val)) next
        val <- as.character(val)
        if (length(val) > 1) val <- paste(val, collapse = ",")
        a <- gsub(paste0("{", nm, "}"), val, a, fixed = TRUE)
      }
    }
    a
  }, character(1))
}
