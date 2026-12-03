# Explicit operator configuration. Session options remain a development-only
# convenience when no operator file is selected; workers always require a file.

.dshpc_config_path <- function() {
  path <- getOption("dshpc.config_file", Sys.getenv("DSHPC_CONFIG_FILE", ""))
  if (!is.character(path) || length(path) != 1L || is.na(path))
    stop("dshpc.config_file must be a single path.", call. = FALSE)
  path
}

.dshpc_config_types <- function() {
  groups <- list(
    boolean = c("external_enforce_local_resources", "external_enforce_runner_concurrency",
      "slurm_request_optional_gpus", "container_run_as_current_user", "runner_registry_autosync",
      "step_cache", "kubernetes_network_policy_enforced"),
    positive_integer = c("max_parallel_steps", "max_jobs_global", "max_jobs_per_user",
      "max_jobs_queued_global", "max_queued_jobs_global", "max_steps_per_job", "max_spec_bytes",
      "default_timeout_secs", "oom_throttle_max_concurrent", "scheduler_scan_limit",
      "default_runner_memory_mb", "default_runner_cpu_slots", "fallback_node_memory_mb",
      "backend_max_output_bytes", "runner_max_log_bytes", "admin_auth_limit",
      "max_artifact_files",
      "kubernetes_run_as_user", "kubernetes_run_as_group"),
    nonnegative_integer = c("max_retries", "memory_reserve_mb", "gpu_memory_reserve_mb",
      "kubernetes_backoff_limit", "kubernetes_ttl_seconds_after_finished"),
    positive_number = c("pending_timeout_hours", "job_expiry_hours", "worker_poll_secs",
      "worker_leader_ttl_secs", "backend_command_timeout_secs", "backend_pull_timeout_secs",
      "max_input_bytes", "max_output_bytes", "min_free_disk_bytes"),
    nonnegative_number = c("oom_throttle_hours", "backend_capabilities_ttl_secs", "runner_registry_sync_secs"),
    auto_integer = c("node_memory_mb", "cpu_slots", "gpu_count", "backend_gpu_count"),
    argv = c("slurm_extra_args", "container_extra_args", "external_submit_cmd",
      "external_status_cmd", "external_cancel_cmd", "backend_capabilities_cmd", "plugin_packages",
      "publisher_packages"),
    mapping = c("runner_overrides"),
    passthrough = c("backend_path_mappings", "path_mappings", "runner_registry_paths"),
    string = c("home", "runtime_revision", "site_default_pool_id", "cell_id", "node_id",
      "slurm_sbatch", "slurm_squeue", "slurm_sacct", "slurm_scancel", "slurm_sinfo",
      "slurm_partition", "slurm_account", "slurm_qos", "slurm_time", "kubernetes_kubectl",
      "kubernetes_context", "kubernetes_namespace", "kubernetes_service_account", "kubernetes_image",
      "kubernetes_image_pull_policy", "kubernetes_pvc", "kubernetes_mount_path", "container_runtime",
      "admin_key",
      "admin_key_file", "sqlite_host_id", "sqlite_filesystem", "units_file", "delegation_policy_file",
      "delegation_python"))
  out <- unlist(lapply(names(groups), function(type)
    stats::setNames(rep(type, length(groups[[type]])), groups[[type]])))
  c(out, worker_autostart = "autostart", scheduler = "scheduler",
    executor_backend = "backend", queue_visibility = "visibility", mode = "mode",
    container_network = "network", container_pull = "pull",
    backend_request_optional_gpus = "gpu_policy")
}

.dshpc_parse_option <- function(name, value, default = NULL) {
  if (is.null(value)) return(NULL)
  type <- unname(.dshpc_config_types()[name])
  if (length(type) == 0L || is.na(type)) {
    type <- if (is.logical(default)) "boolean" else if (is.integer(default))
      "nonnegative_integer" else if (is.numeric(default)) "nonnegative_number" else "passthrough"
  }
  fail <- function(expected) stop("dshpc.", name, " must be ", expected, ".", call. = FALSE)
  scalar <- function(x) length(x) == 1L && !is.list(x) && !is.na(x)
  if (type == "passthrough") return(value)
  if (type == "mapping") {
    if (!is.list(value) || (length(value) && (is.null(names(value)) || any(!nzchar(names(value))))))
      fail("a named mapping")
    return(value)
  }
  if (type == "argv") {
    if (is.list(value)) value <- unlist(value, use.names = FALSE)
    if (!is.character(value) || anyNA(value) || any(grepl("[\r\n]", value)))
      fail("an array of literal strings")
    return(value)
  }
  if (type %in% c("boolean", "autostart")) {
    if (type == "autostart" && identical(value, "auto")) return("auto")
    if (scalar(value) && is.logical(value)) return(value)
    if (scalar(value) && (is.character(value) || is.numeric(value))) {
      key <- tolower(as.character(value))
      if (key %in% c("true", "1")) return(TRUE)
      if (key %in% c("false", "0")) return(FALSE)
    }
    fail(if (type == "autostart") "TRUE, FALSE or 'auto'" else "TRUE or FALSE (or 1/0)")
  }
  if (type == "auto_integer" && identical(value, "auto")) return("auto")
  if (type %in% c("positive_integer", "nonnegative_integer", "positive_number", "nonnegative_number", "auto_integer")) {
    if (!scalar(value) || is.logical(value)) fail("a finite number")
    number <- suppressWarnings(as.numeric(value))
    minimum <- if (type %in% c("positive_integer", "positive_number")) 0 else -1e-100
    if (!is.finite(number) || number <= minimum) fail("a finite positive number (zero only where permitted)")
    if (type %in% c("positive_integer", "nonnegative_integer", "auto_integer")) {
      if (number != floor(number) || number > .Machine$integer.max) fail("a finite whole number")
      return(as.integer(number))
    }
    return(number)
  }
  if (!is.character(value) || !scalar(value) || grepl("[\r\n]", value)) fail("a single string")
  choices <- switch(type, scheduler = c("adaptive", "fifo"),
    backend = c("embedded", "local", "processx", "slurm", "kubernetes", "external"),
    visibility = c("shared", "scoped"), mode = c("development", "production"),
    network = c("none", "host"), pull = c("missing", "always", "never"),
    gpu_policy = c("auto", "always", "never"), NULL)
  if (!is.null(choices) && !value %in% choices) fail(paste(choices, collapse = " or "))
  value
}

.dshpc_load_config <- function(required = FALSE) {
  path <- .dshpc_config_path()
  if (!nzchar(path)) {
    if (required) stop("A worker requires an explicit DSHPC_CONFIG_FILE operator configuration.", call. = FALSE)
    return(NULL)
  }
  if (!file.exists(path) || dir.exists(path) || .dshpc_path_is_symlink(path))
    stop("Operator configuration is unavailable or is a symlink.", call. = FALSE)
  info <- file.info(path)
  if (is.na(info$size) || info$size > 1048576L)
    stop("Operator configuration exceeds its size limit.", call. = FALSE)
  fingerprint <- digest::digest(file = path, algo = "sha256")
  cache <- .dshpc_env$.operator_config
  if (is.list(cache) && identical(cache$path, normalizePath(path)) &&
      identical(cache$identity, fingerprint)) return(cache)
  values <- tryCatch(yaml::read_yaml(path, eval.expr = FALSE),
    error = function(e) stop("Operator configuration is invalid YAML.", call. = FALSE))
  if (!is.list(values) || is.null(names(values)) || anyDuplicated(names(values)) ||
      !identical(values$schema_version, 1L))
    stop("Operator configuration requires schema_version: 1 and a mapping.", call. = FALSE)
  unknown <- setdiff(names(values), c("schema_version", names(.dshpc_config_types())))
  if (length(unknown)) stop("Unknown operator configuration field: ", unknown[[1L]], ".", call. = FALSE)
  values$schema_version <- NULL
  for (name in names(values)) values[[name]] <- .dshpc_parse_option(name, values[[name]])
  if (identical(values$mode, "production")) {
    if (bitwAnd(as.integer(info$mode), as.integer(as.octmode("0022"))) != 0L)
      stop("Production operator configuration must not be group/world writable.", call. = FALSE)
    if (is.null(values$home) || !startsWith(values$home, "/") ||
        !nzchar(values$runtime_revision %||% ""))
      stop("Production configuration requires absolute home and runtime_revision.", call. = FALSE)
  }
  out <- list(path = normalizePath(path), identity = fingerprint, values = values)
  .dshpc_env$.operator_config <- out
  out
}

.dshpc_config_identity <- function() {
  config <- .dshpc_load_config()
  if (is.null(config)) return("development-session-options")
  config$identity
}

.dshpc_assert_worker_config <- function(db = NULL) {
  config <- .dshpc_load_config()
  if (is.null(config)) return(invisible(TRUE))
  close <- is.null(db)
  if (close) { db <- .db_connect(); on.exit(.db_close(db), add = TRUE) }
  leader <- .scheduler_worker_leader(db)
  if (is.null(leader)) return(invisible(TRUE))
  row <- DBI::dbGetQuery(db, "SELECT details_json FROM worker_nodes WHERE worker_id = ?",
    params = list(leader$holder))
  details <- if (nrow(row)) tryCatch(jsonlite::fromJSON(row$details_json[[1L]]), error = function(e) NULL) else NULL
  if (!identical(details$config_identity, config$identity))
    stop("Worker configuration identity differs from the submitting API; restart the supervised worker with the same operator file.", call. = FALSE)
  invisible(TRUE)
}
