# Module: Resource Accounting

#' @keywords internal
.check_quotas <- function(db, owner_id) {
  settings <- .dshpc_settings()
  if (is.finite(settings$max_jobs_per_user)) {
    owner_n <- DBI::dbGetQuery(db,
      "SELECT COUNT(*) AS n FROM jobs
       WHERE owner_id = ? AND state IN ('PENDING','RUNNING','CLONING')",
      params = list(owner_id))$n
    if (owner_n >= settings$max_jobs_per_user)
      stop("Per-user quota exceeded.", call. = FALSE)
  }

  global_n <- DBI::dbGetQuery(db,
    "SELECT COUNT(*) AS n FROM jobs
     WHERE state IN ('PENDING','RUNNING','CLONING')")$n
  if (global_n >= settings$max_queued_jobs_global)
    stop("Global job quota exceeded.", call. = FALSE)
}

#' @keywords internal
.dshpc_settings <- function() {
  list(
    max_parallel_steps = .dshpc_parallel_steps(),
    backend_command_timeout_secs = .dshpc_option("backend_command_timeout_secs", 10),
    backend_pull_timeout_secs = .dshpc_option("backend_pull_timeout_secs", 120),
    backend_max_output_bytes = .dshpc_option("backend_max_output_bytes", 65536L),
    runner_max_log_bytes = .dshpc_option("runner_max_log_bytes", 1048576L),
    kubernetes_network_policy_enforced = .dshpc_option("kubernetes_network_policy_enforced", FALSE),
    kubernetes_run_as_user = .dshpc_option("kubernetes_run_as_user", 65532L),
    kubernetes_run_as_group = .dshpc_option("kubernetes_run_as_group", 65532L),
    max_jobs_global = as.integer(.dshpc_option("max_jobs_global", 32L)),
    max_jobs_per_user = as.numeric(.dshpc_option("max_jobs_per_user", 16L)),
    max_queued_jobs_global = as.integer(.dshpc_option("max_queued_jobs_global",
      .dshpc_option("max_jobs_queued_global", 256L))),
    max_steps_per_job = as.integer(.dshpc_option("max_steps_per_job", 50L)),
    max_spec_bytes = as.integer(.dshpc_option("max_spec_bytes", 10485760L)),
    default_timeout_secs = as.integer(.dshpc_option("default_timeout_secs", 86400L)),
    max_retries = as.integer(.dshpc_option("max_retries", 3L)),
    pending_timeout_hours = as.numeric(.dshpc_option("pending_timeout_hours", 168)),
    job_expiry_hours = as.numeric(.dshpc_option("job_expiry_hours", 720)),
    worker_poll_secs = as.numeric(.dshpc_option("worker_poll_secs", 2)),
    worker_leader_ttl_secs = as.numeric(.dshpc_option("worker_leader_ttl_secs", 30)),
    scheduler = as.character(.dshpc_option("scheduler", "adaptive")),
    executor_backend = as.character(.dshpc_option("executor_backend", "embedded")),
    runtime_revision = .dshpc_option("runtime_revision", ""),
    site_default_pool_id = as.character(
      .dshpc_option("site_default_pool_id", "site-default")),
    external_enforce_local_resources = isTRUE(.dshpc_option("external_enforce_local_resources", FALSE)),
    external_enforce_runner_concurrency = isTRUE(.dshpc_option("external_enforce_runner_concurrency", FALSE)),
    cell_id = as.character(.dshpc_option("cell_id", "auto")),
    node_id = as.character(.dshpc_option("node_id", "auto")),
    worker_autostart = .dshpc_option("worker_autostart", FALSE),
    node_memory_mb = .dshpc_option("node_memory_mb", "auto"),
    memory_reserve_mb = as.integer(.dshpc_option("memory_reserve_mb", 2048L)),
    cpu_slots = .dshpc_option("cpu_slots", "auto"),
    gpu_count = .dshpc_option("gpu_count", "auto"),
    gpu_memory_reserve_mb = as.integer(.dshpc_option("gpu_memory_reserve_mb", 512L)),
    oom_throttle_hours = as.numeric(.dshpc_option("oom_throttle_hours", 24)),
    oom_throttle_max_concurrent = as.integer(.dshpc_option("oom_throttle_max_concurrent", 1L)),
    scheduler_scan_limit = as.integer(.dshpc_option("scheduler_scan_limit", 100L)),
    default_runner_memory_mb = as.integer(.dshpc_option("default_runner_memory_mb", 1024L)),
    default_runner_cpu_slots = as.integer(.dshpc_option("default_runner_cpu_slots", 1L)),
    slurm_sbatch = .dshpc_option("slurm_sbatch", ""),
    slurm_squeue = .dshpc_option("slurm_squeue", ""),
    slurm_sacct = .dshpc_option("slurm_sacct", ""),
    slurm_scancel = .dshpc_option("slurm_scancel", ""),
    slurm_sinfo = .dshpc_option("slurm_sinfo", ""),
    slurm_partition = .dshpc_option("slurm_partition", ""),
    slurm_account = .dshpc_option("slurm_account", ""),
    slurm_qos = .dshpc_option("slurm_qos", ""),
    slurm_time = .dshpc_option("slurm_time", ""),
    slurm_extra_args = .dshpc_option("slurm_extra_args", character(0)),
    slurm_request_optional_gpus = isTRUE(.dshpc_option("slurm_request_optional_gpus", FALSE)),
    kubernetes_kubectl = .dshpc_option("kubernetes_kubectl",
      ""),
    kubernetes_context = .dshpc_option("kubernetes_context",
      ""),
    kubernetes_namespace = .dshpc_option("kubernetes_namespace",
      "default"),
    kubernetes_service_account = .dshpc_option("kubernetes_service_account",
      ""),
    kubernetes_image = .dshpc_option("kubernetes_image",
      ""),
    kubernetes_image_pull_policy = .dshpc_option("kubernetes_image_pull_policy",
      "IfNotPresent"),
    kubernetes_pvc = .dshpc_option("kubernetes_pvc",
      ""),
    kubernetes_mount_path = .dshpc_option("kubernetes_mount_path",
      ""),
    kubernetes_backoff_limit = as.integer(.dshpc_option("kubernetes_backoff_limit",
      "0")),
    kubernetes_ttl_seconds_after_finished = as.integer(
      .dshpc_option("kubernetes_ttl_seconds_after_finished",
        "86400")),
    backend_gpu_count = .dshpc_option("backend_gpu_count",
      "auto"),
    backend_request_optional_gpus = .dshpc_option("backend_request_optional_gpus",
      "auto"),
    backend_capabilities_cmd = .dshpc_option("backend_capabilities_cmd",
      ""),
    backend_capabilities_ttl_secs = as.numeric(.dshpc_option("backend_capabilities_ttl_secs",
      "30")),
    container_runtime = .dshpc_option("container_runtime",
      "auto"),
    container_pull = .dshpc_option("container_pull",
      "missing"),
    container_network = .dshpc_option("container_network",
      "none"),
    container_extra_args = .dshpc_option("container_extra_args", character(0)),
    container_run_as_current_user = isTRUE(.dshpc_option("container_run_as_current_user", TRUE)),
    external_submit_cmd = .dshpc_option("external_submit_cmd", ""),
    external_status_cmd = .dshpc_option("external_status_cmd", ""),
    external_cancel_cmd = .dshpc_option("external_cancel_cmd", ""),
    backend_path_mappings = .dshpc_option("backend_path_mappings",
      .dshpc_option("path_mappings", "")),
    runner_registry_paths = .dshpc_option("runner_registry_paths",
      ""),
    runner_registry_autosync = .dshpc_option("runner_registry_autosync", TRUE),
    runner_registry_sync_secs = as.numeric(.dshpc_option("runner_registry_sync_secs", 30)),
    runner_overrides = .dshpc_option("runner_overrides", list()))
}

.dshpc_parallel_steps <- function() {
  value <- .dshpc_option("max_parallel_steps", 2L)
  if (!is.numeric(value) || length(value) != 1L || is.na(value) ||
      !is.finite(value) || value < 1 || value != floor(value) ||
      value > .Machine$integer.max) {
    stop("dshpc.max_parallel_steps must be a positive whole number.",
      call. = FALSE)
  }
  as.integer(value)
}

# Bound copies and registration independently of the runner's declared resources.
.dshpc_assert_artifact_budget <- function(path, kind = c("input", "output")) {
  kind <- match.arg(kind)
  if (is.null(path) || !length(path)) return(invisible(TRUE))
  if (!is.character(path) || anyNA(path) || any(!nzchar(path)))
    stop("Artifact budget requires file paths.", call. = FALSE)
  # A source may be copied more than once. Keep duplicate paths so that a
  # preflight over an existing directory and its proposed additions measures
  # the resulting tree, including each new copy.
  path <- path[file.exists(path)]
  if (!length(path)) return(invisible(TRUE))
  max_files <- .dshpc_option("max_artifact_files", 4096L)
  max_bytes <- .dshpc_option(paste0("max_", kind, "_bytes"), 268435456)
  pending <- path
  count <- 0L
  bytes <- 0
  while (length(pending)) {
    current <- pending[[1L]]
    pending <- pending[-1L]
    if (.dshpc_path_is_symlink(current))
      stop("Artifact budget cannot follow symlinks.", call. = FALSE)
    count <- count + 1L
    if (count > max_files) stop("Artifact file-count quota exceeded.", call. = FALSE)
    if (dir.exists(current)) {
      children <- list.files(current, all.files = TRUE, full.names = TRUE, no.. = TRUE)
      if (count + length(children) + length(pending) > max_files)
        stop("Artifact file-count quota exceeded.", call. = FALSE)
      pending <- c(pending, children)
    } else {
      info <- .Call(C_dshpc_file_identity, current)
      if (!isTRUE(info$regular) || !identical(as.numeric(info$nlink), 1))
        stop("Artifact must be a regular file with one link.", call. = FALSE)
      bytes <- bytes + info$size
      if (!is.finite(bytes) || bytes > max_bytes)
        stop("Artifact ", kind, " byte quota exceeded.", call. = FALSE)
    }
  }
  invisible(TRUE)
}

.dshpc_check_disk_budget <- function() {
  home <- .dshpc_home()
  free <- .Call(C_dshpc_free_disk, home)
  minimum <- .dshpc_option("min_free_disk_bytes", 67108864L)
  if (length(free) != 1L || !is.finite(free) || free < minimum)
    stop("dsHPC storage is below its free-space watermark; operator cleanup is required.", call. = FALSE)
  invisible(TRUE)
}
