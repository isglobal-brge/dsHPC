# Module: Executor Backends
#
# The embedded backend runs allowlisted artifact runners as local processx
# children. External backends keep the same runner contracts but delegate
# resource enforcement to a site scheduler such as Slurm or a site-provided
# wrapper. User job specs never carry executable scheduler commands; these are
# admin options only.

#' @keywords internal
.executor_backend_name <- function(settings = .dshpc_settings()) {
  value <- tolower(as.character(settings$executor_backend %||% "embedded")[1])
  if (!nzchar(value)) value <- "embedded"
  if (value %in% c("local", "processx")) return("embedded")
  if (value %in% c("slurm", "kubernetes", "external", "embedded")) return(value)
  value
}

#' @keywords internal
.executor_delegates_resources <- function(settings = .dshpc_settings()) {
  !isTRUE(settings$external_enforce_local_resources) &&
    .executor_backend_name(settings) %in% c("slurm", "kubernetes", "external")
}

#' @keywords internal
.executor_enforces_runner_concurrency <- function(settings = .dshpc_settings()) {
  if (identical(.executor_backend_name(settings), "embedded")) return(TRUE)
  isTRUE(settings$external_enforce_runner_concurrency)
}

#' @keywords internal
.executor_backend_status <- function(settings = .dshpc_settings()) {
  backend <- .executor_backend_name(settings)
  out <- list(
    backend = backend,
    available = TRUE,
    delegates_resources = .executor_delegates_resources(settings),
    reason = "ok",
    commands = list(),
    capabilities = .backend_capabilities(settings),
    container = .backend_container_status(settings),
    path_mappings = .backend_path_mappings(settings))

  if (identical(backend, "embedded")) return(out)

  if (identical(backend, "slurm")) {
    cmds <- list(
      sbatch = .backend_resolve_cmd(settings$slurm_sbatch, "sbatch"),
      squeue = .backend_resolve_cmd(settings$slurm_squeue, "squeue"),
      sacct = .backend_resolve_cmd(settings$slurm_sacct, "sacct"),
      scancel = .backend_resolve_cmd(settings$slurm_scancel, "scancel"))
    out$commands <- cmds
    out$available <- nzchar(cmds$sbatch)
    if (!out$available) out$reason <- "sbatch_not_found"
    return(out)
  }

  if (identical(backend, "external")) {
    cmds <- list(
      submit = .backend_command_parts(settings$external_submit_cmd)$command,
      status = .backend_command_parts(settings$external_status_cmd)$command,
      cancel = .backend_command_parts(settings$external_cancel_cmd)$command)
    out$commands <- cmds
    out$available <- nzchar(cmds$submit) && nzchar(cmds$status)
    if (!out$available) out$reason <- "external_submit_or_status_not_configured"
    return(out)
  }

  if (identical(backend, "kubernetes")) {
    contract <- .backend_kubernetes_contract(settings)
    out$commands <- list(kubectl = contract$kubectl)
    out$kubernetes <- contract
    out$available <- nzchar(contract$kubectl) && nzchar(contract$pvc)
    out$reason <- if (!nzchar(contract$kubectl)) {
      "kubectl_not_found"
    } else if (!nzchar(contract$pvc)) {
      "kubernetes_pvc_not_configured"
    } else {
      "ok"
    }
    return(out)
  }

  out$available <- FALSE
  out$reason <- paste0("unsupported_executor_backend:", backend)
  out
}

#' @keywords internal
.backend_resolve_cmd <- function(configured, fallback) {
  configured <- as.character(configured %||% "")[1]
  if (nzchar(configured)) {
    if (grepl("[/\\\\]", configured)) {
      return(if (file.exists(configured)) configured else "")
    }
    found <- Sys.which(configured)
    return(if (length(found) == 1 && nzchar(found)) unname(found) else "")
  }
  found <- Sys.which(fallback)
  if (length(found) == 1 && nzchar(found)) unname(found) else ""
}

#' @keywords internal
.backend_command_parts <- function(value) {
  if (is.null(value) || length(value) == 0)
    return(list(command = "", args = character(0)))
  value <- as.character(value)
  value <- value[nzchar(value)]
  if (length(value) == 0) return(list(command = "", args = character(0)))
  list(command = value[1], args = value[-1])
}

#' @keywords internal
.backend_container_status <- function(settings = .dshpc_settings()) {
  runtime <- .backend_resolve_container_runtime(settings$container_runtime)
  list(runtime = runtime$name, command = runtime$command,
       available = nzchar(runtime$command),
       pull = as.character(settings$container_pull %||% "missing"),
       network = as.character(settings$container_network %||% "none"))
}

#' @keywords internal
.backend_resolve_container_runtime <- function(value = "auto") {
  value <- tolower(as.character(value %||% "auto")[1])
  if (!nzchar(value) || identical(value, "none") || identical(value, "false"))
    return(list(name = "none", command = ""))
  candidates <- if (identical(value, "auto")) c("docker", "podman", "apptainer", "singularity") else value
  for (candidate in candidates) {
    cmd <- .backend_resolve_cmd(candidate, candidate)
    if (nzchar(cmd)) return(list(name = candidate, command = cmd))
  }
  list(name = value, command = "")
}

#' @keywords internal
.backend_runner_container <- function(runner_config, settings = .dshpc_settings()) {
  container <- runner_config$container %||% list()
  image <- container$image %||% runner_config$image %||%
    runner_config$container_image %||% ""
  image <- as.character(image %||% "")[1]
  if (!nzchar(image)) return(NULL)
  runtime_value <- container$runtime %||% settings$container_runtime
  runtime <- .backend_resolve_container_runtime(runtime_value)
  list(
    image = image,
    runtime = runtime,
    command = container$command %||% runner_config$container_command %||% NULL,
    args_template = container$args_template %||% runner_config$container_args_template %||% NULL,
    pull = container$pull %||% settings$container_pull,
    workdir = container$workdir %||% NULL,
    extra_args = c(as.character(settings$container_extra_args %||% character(0)),
                   as.character(container$extra_args %||% character(0))))
}

#' @keywords internal
.backend_gpu_request <- function(profile, settings = .dshpc_settings()) {
  required <- as.integer(profile$gpus %||% 0L)
  optional <- as.integer(profile$optional_gpus %||% 0L)
  policy <- tolower(as.character(settings$backend_request_optional_gpus %||% "auto")[1])
  capacity <- .backend_gpu_capacity(settings)
  backend_count_raw <- capacity$configured
  backend_count <- capacity$count
  requested <- required
  if (requested <= 0L && optional > 0L) {
    if (policy %in% c("always", "true", "yes", "1")) {
      requested <- optional
    } else if (policy %in% c("never", "false", "no", "0")) {
      requested <- 0L
    } else if (is.finite(backend_count) && backend_count > 0L) {
      requested <- min(optional, backend_count)
    } else if (isTRUE(settings$slurm_request_optional_gpus)) {
      requested <- optional
    }
  }
  list(required = required, optional = optional, requested = requested,
       policy = policy, backend_gpu_count = backend_count_raw,
       backend_gpu_source = capacity$source)
}

#' @keywords internal
.backend_gpu_capacity <- function(settings = .dshpc_settings()) {
  configured <- settings$backend_gpu_count %||% "auto"
  if (is.numeric(configured) && length(configured) == 1 && is.finite(configured)) {
    return(list(count = max(0L, as.integer(configured)),
                source = "option", configured = configured))
  }
  configured_chr <- as.character(configured %||% "auto")[1]
  if (!nzchar(configured_chr)) configured_chr <- "auto"
  if (!identical(tolower(configured_chr), "auto")) {
    num <- suppressWarnings(as.integer(configured_chr))
    if (is.finite(num)) {
      return(list(count = max(0L, num), source = "option",
                  configured = configured_chr))
    }
  }

  caps <- .backend_capabilities(settings)
  count <- suppressWarnings(as.integer(caps$gpus %||% NA_integer_))
  if (is.finite(count)) {
    return(list(count = max(0L, count),
                source = caps$source %||% "backend_capabilities",
                configured = configured_chr))
  }
  list(count = NA_integer_, source = caps$source %||% "unknown",
       configured = configured_chr)
}

#' @keywords internal
.backend_capabilities <- function(settings = .dshpc_settings(), force = FALSE) {
  backend <- .executor_backend_name(settings)
  key <- paste(backend,
               paste(as.character(settings$backend_capabilities_cmd %||% ""), collapse = "\001"),
               as.character(settings$slurm_sinfo %||% ""),
               as.character(settings$slurm_partition %||% ""),
               sep = "\002")
  ttl <- suppressWarnings(as.numeric(settings$backend_capabilities_ttl_secs %||% 30))
  if (!is.finite(ttl) || ttl < 0) ttl <- 30
  cache <- .dshpc_env$.backend_capabilities_cache
  now <- Sys.time()
  if (!force && is.list(cache) && identical(cache$key, key) &&
      isTRUE(difftime(now, cache$time, units = "secs") < ttl)) {
    return(cache$value)
  }

  value <- switch(backend,
    slurm = .backend_slurm_capabilities(settings),
    external = .backend_external_capabilities(settings),
    kubernetes = .backend_external_capabilities(settings),
    embedded = .backend_local_capabilities(settings),
    list(source = "unsupported", available = FALSE, gpus = NA_integer_,
         gpu_memory_mb = NA_integer_))
  .dshpc_env$.backend_capabilities_cache <- list(key = key, time = now,
                                                  value = value)
  value
}

#' @keywords internal
.backend_local_capabilities <- function(settings = .dshpc_settings()) {
  gpu <- .scheduler_gpu_inventory(settings)
  list(source = gpu$backend, available = TRUE, gpus = gpu$count,
       gpu_memory_mb = gpu$total_memory_mb)
}

#' @keywords internal
.backend_external_capabilities <- function(settings = .dshpc_settings()) {
  cmd <- .backend_command_parts(settings$backend_capabilities_cmd)
  if (!nzchar(cmd$command)) {
    return(list(source = "external_capabilities_not_configured",
                available = FALSE, gpus = NA_integer_,
                gpu_memory_mb = NA_integer_))
  }
  out <- tryCatch(.dshpc_system2(cmd$command, cmd$args, stdout = TRUE, stderr = TRUE),
    error = function(e) structure(character(0), status = 127L,
                                  condition = conditionMessage(e)))
  status <- attr(out, "status") %||% 0L
  if (!identical(as.integer(status), 0L)) {
    return(list(source = "external_capabilities_cmd_failed",
                available = FALSE, gpus = NA_integer_,
                gpu_memory_mb = NA_integer_))
  }
  .backend_parse_capabilities_output(out, "external_capabilities_cmd")
}

#' @keywords internal
.backend_slurm_capabilities <- function(settings = .dshpc_settings()) {
  sinfo <- .backend_resolve_cmd(settings$slurm_sinfo, "sinfo")
  if (!nzchar(sinfo)) {
    return(list(source = "slurm_sinfo_not_found", available = FALSE,
                gpus = NA_integer_, gpu_memory_mb = NA_integer_))
  }
  args <- c("-h", "-o", "%G")
  if (nzchar(settings$slurm_partition %||% "")) {
    args <- c("-p", settings$slurm_partition, args)
  }
  out <- tryCatch(.dshpc_system2(sinfo, args, stdout = TRUE, stderr = FALSE),
    error = function(e) structure(character(0), status = 127L))
  status <- attr(out, "status") %||% 0L
  if (!identical(as.integer(status), 0L)) {
    return(list(source = "slurm_sinfo_failed", available = FALSE,
                gpus = NA_integer_, gpu_memory_mb = NA_integer_))
  }
  list(source = "slurm_sinfo", available = TRUE,
       gpus = .backend_parse_slurm_gpu_count(out),
       gpu_memory_mb = NA_integer_)
}

#' @keywords internal
.backend_parse_capabilities_output <- function(lines, source) {
  text <- paste(lines, collapse = "\n")
  json <- trimws(text)
  if (nzchar(json) && substr(json, 1, 1) %in% c("{", "[")) {
    parsed <- tryCatch(jsonlite::fromJSON(json, simplifyVector = FALSE),
      error = function(e) NULL)
    if (is.list(parsed)) {
      resources <- parsed$resources %||% list()
      gpus <- parsed$gpus %||% parsed$gpu_count %||%
        parsed$backend_gpu_count %||% resources$gpus %||% resources$gpu_count
      gpu_mem <- parsed$gpu_memory_mb %||% resources$gpu_memory_mb
      return(list(source = source, available = TRUE,
                  gpus = .backend_first_integer(gpus),
                  gpu_memory_mb = .backend_first_integer(gpu_mem)))
    }
  }

  pairs <- list()
  for (line in lines) {
    pair <- strsplit(trimws(line), "=", fixed = TRUE)[[1]]
    if (length(pair) >= 2) {
      pairs[[tolower(trimws(pair[1]))]] <- trimws(paste(pair[-1], collapse = "="))
    }
  }
  gpus <- pairs$gpus %||% pairs$gpu_count %||%
    pairs$backend_gpu_count %||% pairs$dshpc_backend_gpu_count
  gpu_mem <- pairs$gpu_memory_mb %||% pairs$backend_gpu_memory_mb
  list(source = source, available = TRUE,
       gpus = .backend_first_integer(gpus),
       gpu_memory_mb = .backend_first_integer(gpu_mem))
}

#' @keywords internal
.backend_first_integer <- function(value) {
  if (is.null(value)) return(NA_integer_)
  num <- suppressWarnings(as.integer(value[1]))
  if (is.finite(num)) num else NA_integer_
}

#' @keywords internal
.backend_parse_slurm_gpu_count <- function(lines) {
  if (length(lines) == 0) return(NA_integer_)
  counts <- integer(0)
  for (line in lines) {
    tokens <- unlist(strsplit(line, "[,[:space:]]+"))
    tokens <- tokens[nzchar(tokens)]
    for (token in tokens) {
      token <- sub("\\(.*$", "", token)
      if (!grepl("(^|/)gpu(:|$)", token, ignore.case = TRUE)) next
      match <- regexec("(^|/)gpu(?::[^:]+)?:(\\d+)$", token,
                       ignore.case = TRUE)
      parts <- regmatches(token, match)[[1]]
      if (length(parts) >= 3) {
        counts <- c(counts, as.integer(parts[3]))
      } else {
        counts <- c(counts, 1L)
      }
    }
  }
  if (length(counts) == 0) return(0L)
  max(counts, na.rm = TRUE)
}

#' @keywords internal
.backend_path_mappings <- function(settings = .dshpc_settings()) {
  value <- settings$backend_path_mappings %||% list()
  if (is.character(value) && length(value) > 0 && !is.null(names(value)) &&
      any(nzchar(names(value)))) {
    value <- lapply(names(value), function(local) {
      list(local = local, backend = unname(value[[local]]))
    })
  } else if (is.character(value) && length(value) == 1 && nzchar(value)) {
    if (startsWith(trimws(value), "[") || startsWith(trimws(value), "{")) {
      value <- tryCatch(jsonlite::fromJSON(value, simplifyVector = FALSE),
        error = function(e) value)
    } else {
      parts <- strsplit(value, ";", fixed = TRUE)[[1]]
      value <- lapply(parts[nzchar(parts)], function(x) {
        pair <- strsplit(x, "=", fixed = TRUE)[[1]]
        list(local = pair[1] %||% "", backend = pair[2] %||% "")
      })
    }
  }

  rows <- list()
  if (is.list(value) && length(value) > 0) {
    for (item in value) {
      if (is.null(item)) next
      if (is.character(item) && length(item) >= 2) {
        local <- item[[1]]
        backend <- item[[2]]
      } else {
        local <- item$local %||% item$from %||% item$rock %||% item$container
        backend <- item$backend %||% item$to %||% item$host %||% item$external
      }
      local <- .backend_trim_path(as.character(local %||% ""))
      backend <- .backend_trim_path(as.character(backend %||% ""))
      if (nzchar(local) && nzchar(backend)) {
        rows[[length(rows) + 1L]] <- data.frame(local = local, backend = backend,
          stringsAsFactors = FALSE)
      }
    }
  }
  if (length(rows) == 0)
    return(data.frame(local = character(0), backend = character(0),
      stringsAsFactors = FALSE))
  out <- do.call(rbind, rows)
  out[order(nchar(out$local), decreasing = TRUE), , drop = FALSE]
}

#' @keywords internal
.backend_trim_path <- function(path) {
  path <- as.character(path %||% "")[1]
  if (!nzchar(path)) return("")
  if (identical(path, "/")) return("/")
  sub("/+$", "", path)
}

#' @keywords internal
.backend_map_path <- function(path, direction = c("local_to_backend", "backend_to_local"),
                              settings = .dshpc_settings()) {
  direction <- match.arg(direction)
  if (is.null(path) || length(path) == 0) return(path)
  maps <- .backend_path_mappings(settings)
  if (nrow(maps) == 0) return(path)
  vapply(as.character(path), function(one) {
    if (is.na(one) || !nzchar(one)) return(one)
    for (i in seq_len(nrow(maps))) {
      from <- if (identical(direction, "local_to_backend")) maps$local[i] else maps$backend[i]
      to <- if (identical(direction, "local_to_backend")) maps$backend[i] else maps$local[i]
      if (identical(one, from) || startsWith(one, paste0(from, "/"))) {
        return(paste0(to, substring(one, nchar(from) + 1L)))
      }
    }
    one
  }, character(1), USE.NAMES = FALSE)
}

#' @keywords internal
.backend_map_text <- function(x, direction = c("local_to_backend", "backend_to_local"),
                              settings = .dshpc_settings()) {
  direction <- match.arg(direction)
  if (is.null(x) || length(x) == 0) return(x)
  maps <- .backend_path_mappings(settings)
  if (nrow(maps) == 0) return(x)
  out <- as.character(x)
  for (i in seq_len(nrow(maps))) {
    from <- if (identical(direction, "local_to_backend")) maps$local[i] else maps$backend[i]
    to <- if (identical(direction, "local_to_backend")) maps$backend[i] else maps$local[i]
    out <- gsub(from, to, out, fixed = TRUE)
  }
  names(out) <- names(x)
  out
}

#' @keywords internal
.backend_map_prepared <- function(prepared, settings = .dshpc_settings()) {
  mapped <- prepared
  container <- .backend_runner_container(prepared$runner_config, settings)
  if (!is.null(container)) {
    command <- container$command %||% prepared$raw_command %||% prepared$command
    mapped$command <- as.character(command)[1]
    if (!is.null(container$args_template)) {
      cfg <- prepared$runner_config
      cfg$args_template <- container$args_template
      mapped$args <- .build_runner_args(cfg, prepared$step,
        prepared$step_dir, prepared$input_dir,
        request_file = prepared$request_file, runner_dir = prepared$runner_dir)
    }
  }
  mapped$command <- .backend_map_text(mapped$command, "local_to_backend", settings)
  mapped$args <- .backend_map_text(mapped$args, "local_to_backend", settings)
  mapped$env_vars <- .backend_map_text(prepared$env_vars, "local_to_backend", settings)
  mapped$input_dir <- .backend_map_path(prepared$input_dir, "local_to_backend", settings)
  mapped$request_dir <- .backend_map_path(prepared$request_dir, "local_to_backend", settings)
  mapped$request_file <- .backend_map_path(prepared$request_file, "local_to_backend", settings)
  mapped$local_input_dir <- prepared$input_dir
  mapped$local_request_dir <- prepared$request_dir
  mapped$output_dir <- .backend_map_path(prepared$output_dir, "local_to_backend", settings)
  mapped$step_dir <- .backend_map_path(prepared$step_dir, "local_to_backend", settings)
  mapped$script_path <- .backend_map_path(prepared$script_path, "local_to_backend", settings)
  mapped$local_step_dir <- prepared$step_dir
  mapped$local_output_dir <- prepared$output_dir
  mapped$local_script_path <- prepared$script_path
  profile <- .scheduler_runner_profile(prepared$step$runner, settings)
  gpu_request <- .backend_gpu_request(profile, settings)
  mapped$env_vars <- c(mapped$env_vars,
    DSHPC_BACKEND_STEP_DIR = mapped$step_dir,
    DSHPC_BACKEND_OUTPUT_DIR = mapped$output_dir,
    DSHPC_BACKEND_STEP_SCRIPT = mapped$script_path,
    DSHPC_LOCAL_STEP_DIR = prepared$step_dir,
    DSHPC_LOCAL_OUTPUT_DIR = prepared$output_dir,
    DSHPC_LOCAL_STEP_SCRIPT = prepared$script_path,
    DSHPC_GPUS = as.character(gpu_request$requested %||% 0L),
    DSHPC_GPUS_REQUIRED = as.character(gpu_request$required %||% 0L),
    DSHPC_GPUS_OPTIONAL = as.character(gpu_request$optional %||% 0L),
    DSHPC_GPUS_REQUESTED = as.character(gpu_request$requested %||% 0L),
    DSHPC_GPU_POLICY = gpu_request$policy %||% "auto",
    DSHPC_BACKEND_GPU_COUNT = as.character(gpu_request$backend_gpu_count %||% "auto"),
    DSHPC_BACKEND_GPU_SOURCE = as.character(gpu_request$backend_gpu_source %||% "unknown"))
  mapped
}

#' @keywords internal
.backend_submit_artifact_step <- function(db, job_id, step_index, step,
                                          step_dir, input_dir,
                                          prepared = NULL,
                                          settings = .dshpc_settings()) {
  backend <- .executor_backend_name(settings)
  if (identical(backend, "embedded"))
    stop("Internal error: embedded backend should use processx.", call. = FALSE)

  status <- .executor_backend_status(settings)
  if (!isTRUE(status$available))
    stop("Executor backend '", backend, "' is not available: ",
         status$reason, call. = FALSE)

  if (is.null(prepared))
    prepared <- .prepare_artifact_command(db, job_id, step_index, step, step_dir, input_dir)
  prepared <- .dshpc_prepare_delegated_step(db, job_id, step_index,
    step_dir, input_dir, prepared, settings)
  local_script <- file.path(step_dir, "run_step.sh")
  prepared$script_path <- local_script
  backend_prepared <- .backend_map_prepared(prepared, settings)

  if (identical(backend, "slurm")) {
    external_id <- .backend_submit_slurm(job_id, step_index, step, step_dir,
      backend_prepared, settings)
  } else if (identical(backend, "kubernetes")) {
    external_id <- .backend_submit_kubernetes(job_id, step_index, step,
      step_dir, backend_prepared, settings)
  } else if (identical(backend, "external")) {
    external_id <- .backend_submit_external(job_id, step_index, step, step_dir,
      backend_prepared, settings)
  } else {
    stop("Executor backend '", backend, "' cannot submit artifact steps yet.",
         call. = FALSE)
  }

  .backend_write_external_marker(step_dir, backend, external_id)
  .store_update_step(db, job_id, step_index,
    external_backend = backend,
    external_id = external_id,
    external_status = "submitted")
  .store_update_job(db, job_id, worker_pid = NA_integer_)
  .db_log_event(db, job_id, "artifact_submitted",
    list(step_index = step_index, runner = step$runner %||% NA_character_,
         backend = backend, external_id = external_id))
  external_id
}

#' Persist external backend identity before the DB update commits
#' @keywords internal
.backend_write_external_marker <- function(step_dir, backend, external_id,
                                           status = "submitted") {
  if (is.na(external_id) || !nzchar(external_id)) return(invisible(FALSE))
  marker <- list(
    backend = as.character(backend %||% ""),
    external_id = as.character(external_id),
    status = as.character(status %||% "submitted"),
    written_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC"))
  path <- file.path(step_dir, "external_backend.json")
  tmp <- paste0(path, ".tmp")
  .dshpc_with_private_umask(writeLines(
    jsonlite::toJSON(marker, auto_unbox = TRUE, pretty = TRUE), tmp))
  tryCatch(Sys.chmod(tmp, "0660", use_umask = FALSE),
           error = function(e) NULL)
  if (!file.rename(tmp, path)) {
    unlink(tmp, force = TRUE)
    stop("External backend state could not be persisted.", call. = FALSE)
  }
  invisible(TRUE)
}

#' Read an external backend recovery marker
#' @keywords internal
.backend_read_external_marker <- function(step_dir) {
  path <- file.path(step_dir, "external_backend.json")
  if (!file.exists(path) || .dshpc_path_is_symlink(path)) return(NULL)
  marker <- tryCatch(jsonlite::fromJSON(readLines(path, warn = FALSE),
    simplifyVector = FALSE), error = function(e) NULL)
  if (!is.list(marker)) return(NULL)
  backend <- marker$backend %||% ""
  external_id <- marker$external_id %||% ""
  if (!is.character(backend) || length(backend) != 1L || is.na(backend) ||
      !backend %in% c("slurm", "kubernetes", "external") ||
      !.backend_valid_external_id(external_id)) return(NULL)
  marker
}

#' @keywords internal
.backend_valid_external_id <- function(external_id) {
  if (!is.character(external_id) || length(external_id) != 1L ||
      is.na(external_id)) return(FALSE)
  bytes <- nchar(external_id, type = "bytes", allowNA = TRUE)
  !is.na(bytes) && bytes >= 1L && bytes <= 256L &&
    isTRUE(grepl("^[A-Za-z0-9][A-Za-z0-9._:-]*$", external_id,
      useBytes = TRUE))
}

#' @keywords internal
.backend_slurm_time <- function(settings = .dshpc_settings()) {
  configured <- as.character(settings$slurm_time %||% "")[1]
  if (!is.na(configured) && nzchar(trimws(configured))) return(trimws(configured))

  seconds <- suppressWarnings(as.numeric(
    settings$default_timeout_secs %||% NA_real_))[1]
  if (!is.finite(seconds) || seconds <= 0) return("")
  seconds <- ceiling(seconds)
  days <- floor(seconds / 86400)
  remainder <- seconds - days * 86400
  hours <- floor(remainder / 3600)
  minutes <- floor((remainder - hours * 3600) / 60)
  seconds <- remainder - hours * 3600 - minutes * 60
  if (days > 0) {
    sprintf("%d-%02d:%02d:%02d", days, hours, minutes, seconds)
  } else {
    sprintf("%02d:%02d:%02d", hours, minutes, seconds)
  }
}

#' @keywords internal
.backend_submit_slurm <- function(job_id, step_index, step, step_dir,
                                  prepared, settings = .dshpc_settings()) {
  sbatch <- .backend_resolve_cmd(settings$slurm_sbatch, "sbatch")
  if (!nzchar(sbatch)) stop("sbatch not found.", call. = FALSE)

  script <- file.path(step_dir, "run_step.sh")
  .backend_write_step_script(script, prepared, settings = settings)

  profile <- .scheduler_runner_profile(step$runner, settings)
  job_name <- paste0("dshpc_", substr(gsub("[^A-Za-z0-9]", "", job_id), 1, 16),
    "_", step_index)
  args <- c("--parsable",
    "--export=NONE",
    paste0("--job-name=", job_name),
    "--output=/dev/null",
    "--error=/dev/null",
    paste0("--chdir=", prepared$step_dir),
    paste0("--cpus-per-task=", max(1L, as.integer(profile$cpu_slots %||% 1L))),
    paste0("--mem=", max(1L, as.integer(profile$memory_mb %||% 1L))))

  if (nzchar(settings$slurm_partition %||% ""))
    args <- c(args, paste0("--partition=", settings$slurm_partition))
  if (nzchar(settings$slurm_account %||% ""))
    args <- c(args, paste0("--account=", settings$slurm_account))
  if (nzchar(settings$slurm_qos %||% ""))
    args <- c(args, paste0("--qos=", settings$slurm_qos))
  slurm_time <- .backend_slurm_time(settings)
  if (nzchar(slurm_time)) args <- c(args, paste0("--time=", slurm_time))

  gpu_request <- .backend_gpu_request(profile, settings)
  gpu_n <- as.integer(gpu_request$requested %||% 0L)
  if (gpu_n > 0L) args <- c(args, paste0("--gres=gpu:", gpu_n))

  extra <- as.character(settings$slurm_extra_args %||% character(0))
  if (length(extra) > 0) args <- c(args, extra[nzchar(extra)])
  args <- c(args, prepared$script_path)

  stderr_path <- tempfile("dshpc_sbatch_stderr_")
  on.exit(unlink(stderr_path, force = TRUE), add = TRUE)
  out <- tryCatch(suppressWarnings(.dshpc_system2(sbatch, args, stdout = TRUE,
    stderr = stderr_path)),
    error = function(e) stop("sbatch failed: ", "control command failed", call. = FALSE))
  status <- attr(out, "status")
  stderr <- if (file.exists(stderr_path)) {
    tryCatch(readLines(stderr_path, warn = FALSE), error = function(e) character(0))
  } else character(0)
  if (!is.null(status) && !identical(as.integer(status), 0L)) {
    stop("sbatch control command failed (status ", status, ").", call. = FALSE)
  }
  lines <- trimws(out[nzchar(trimws(out))])
  if (length(lines) != 1L ||
      !grepl("^[0-9]+(;[^;[:space:]]+)?$", lines[1])) {
    stop("sbatch did not return a valid parsable job id.", call. = FALSE)
  }
  id <- strsplit(lines[1], ";", fixed = TRUE)[[1]][1]
  id
}

#' @keywords internal
.backend_submit_external <- function(job_id, step_index, step, step_dir,
                                     prepared, settings = .dshpc_settings()) {
  submit <- .backend_command_parts(settings$external_submit_cmd)
  if (!nzchar(submit$command))
    stop("External submit command is not configured.", call. = FALSE)

  script <- file.path(step_dir, "run_step.sh")
  .backend_write_step_script(script, prepared, settings = settings)
  profile <- .scheduler_runner_profile(step$runner, settings)
  gpu_request <- .backend_gpu_request(profile, settings)
  env <- c(
    DSHPC_JOB_ID = job_id,
    DSHPC_STEP_INDEX = as.character(step_index),
    DSHPC_RUNNER = step$runner %||% "",
    DSHPC_STEP_DIR = prepared$step_dir,
    DSHPC_OUTPUT_DIR = prepared$output_dir,
    DSHPC_STEP_SCRIPT = prepared$script_path,
    DSHPC_BACKEND_STEP_DIR = prepared$step_dir,
    DSHPC_BACKEND_OUTPUT_DIR = prepared$output_dir,
    DSHPC_BACKEND_STEP_SCRIPT = prepared$script_path,
    DSHPC_LOCAL_STEP_DIR = prepared$local_step_dir %||% step_dir,
    DSHPC_LOCAL_OUTPUT_DIR = prepared$local_output_dir %||% file.path(step_dir, "output"),
    DSHPC_LOCAL_STEP_SCRIPT = prepared$local_script_path %||% script,
    DSHPC_MEMORY_MB = as.character(max(1L, as.integer(profile$memory_mb %||% 1L))),
    DSHPC_CPU_SLOTS = as.character(max(1L, as.integer(profile$cpu_slots %||% 1L))),
    DSHPC_TIMEOUT_SECS = as.character(min(settings$default_timeout_secs %||% 86400L,
      prepared$runner_config$timeout_secs %||% 86400L)),
    .backend_control_environment(settings),
    DSHPC_GPUS = as.character(gpu_request$requested %||% 0L),
    DSHPC_GPUS_REQUIRED = as.character(gpu_request$required %||% 0L),
    DSHPC_GPUS_OPTIONAL = as.character(gpu_request$optional %||% 0L),
    DSHPC_GPUS_REQUESTED = as.character(gpu_request$requested %||% 0L),
    DSHPC_GPU_POLICY = gpu_request$policy %||% "auto",
    DSHPC_BACKEND_GPU_COUNT = as.character(gpu_request$backend_gpu_count %||% "auto"),
    DSHPC_BACKEND_GPU_SOURCE = as.character(gpu_request$backend_gpu_source %||% "unknown"))
  stderr_path <- tempfile("dshpc_external_submit_stderr_")
  on.exit(unlink(stderr_path, force = TRUE), add = TRUE)
  out <- tryCatch(suppressWarnings(.dshpc_system2(submit$command, submit$args,
    stdout = TRUE, stderr = stderr_path, env = .backend_env(env),
    timeout = settings$backend_command_timeout_secs %||% 10)), error = function(e)
      stop("External submit failed: ", "control command failed", call. = FALSE))
  status <- attr(out, "status")
  stderr <- if (file.exists(stderr_path)) {
    tryCatch(readLines(stderr_path, warn = FALSE), error = function(e) character(0))
  } else character(0)
  if (!is.null(status) && !identical(as.integer(status), 0L)) {
    stop("External submit control command failed (status ", status, ").", call. = FALSE)
  }
  if (length(out) != 1L || !.backend_valid_external_id(out[1]))
    stop("External submit did not return a valid job id.", call. = FALSE)
  out[1]
}

#' Kubernetes backend contract resolved from server options
#' @keywords internal
.backend_kubernetes_contract <- function(settings = .dshpc_settings()) {
  local_home <- .dshpc_home(must_exist = FALSE)
  backend_home <- .backend_map_path(local_home, "local_to_backend", settings)
  mount_path <- as.character(settings$kubernetes_mount_path %||% "")[1]
  if (!nzchar(mount_path)) mount_path <- backend_home

  backoff <- suppressWarnings(as.integer(settings$kubernetes_backoff_limit %||% 0L))
  if (!is.finite(backoff) || backoff < 0L) backoff <- 0L
  ttl <- suppressWarnings(as.integer(
    settings$kubernetes_ttl_seconds_after_finished %||% NA_integer_))
  if (!is.finite(ttl) || ttl < 0L) ttl <- NA_integer_

  namespace <- as.character(settings$kubernetes_namespace %||% "default")[1]
  if (!nzchar(namespace)) namespace <- "default"

  list(
    kubectl = .backend_resolve_cmd(settings$kubernetes_kubectl, "kubectl"),
    context = as.character(settings$kubernetes_context %||% "")[1],
    namespace = namespace,
    service_account = as.character(settings$kubernetes_service_account %||% "")[1],
    image = as.character(settings$kubernetes_image %||% "")[1],
    image_pull_policy = as.character(
      settings$kubernetes_image_pull_policy %||% "IfNotPresent")[1],
    pvc = as.character(settings$kubernetes_pvc %||% "")[1],
    mount_path = mount_path,
    backoff_limit = backoff,
    ttl_seconds_after_finished = ttl)
}

#' @keywords internal
.backend_kubectl_args <- function(settings, args) {
  contract <- .backend_kubernetes_contract(settings)
  prefix <- character(0)
  if (nzchar(contract$context)) prefix <- c(prefix, "--context", contract$context)
  if (nzchar(contract$namespace)) prefix <- c(prefix, "--namespace", contract$namespace)
  c(prefix, args)
}

#' @keywords internal
.backend_submit_kubernetes <- function(job_id, step_index, step, step_dir,
                                       prepared, settings = .dshpc_settings()) {
  contract <- .backend_kubernetes_contract(settings)
  if (!nzchar(contract$kubectl)) stop("kubectl not found.", call. = FALSE)
  if (!nzchar(contract$pvc)) {
    stop("Kubernetes backend requires dshpc.kubernetes_pvc.", call. = FALSE)
  }

  image <- .backend_kubernetes_image(prepared, settings)
  if (!nzchar(image)) {
    stop("Kubernetes backend requires a runner container image or ",
         "dshpc.kubernetes_image.", call. = FALSE)
  }

  job_name <- .backend_kubernetes_job_name(job_id, step_index)
  manifest <- .backend_kubernetes_job_manifest(job_name, job_id, step_index,
    step, prepared, image, contract, settings)
  if (identical(settings$container_network %||% "none", "none")) {
    if (!isTRUE(settings$kubernetes_network_policy_enforced))
      stop("Kubernetes network isolation requires operator confirmation that the CNI enforces NetworkPolicy.", call. = FALSE)
    policy <- .backend_kubernetes_network_policy(job_name, job_id, step_index)
    applied <- .dshpc_system2(contract$kubectl,
      .backend_kubectl_args(settings, c("apply", "-f", "-", "-o", "name")),
      input = jsonlite::toJSON(policy, auto_unbox = TRUE, null = "null"),
      stdout = TRUE, stderr = TRUE)
    if (!identical(as.integer(attr(applied, "status") %||% 0L), 0L))
      stop("Kubernetes NetworkPolicy admission failed; runner was not submitted.", call. = FALSE)
  }
  manifest_json <- jsonlite::toJSON(manifest, auto_unbox = TRUE,
    null = "null", pretty = TRUE)

  out <- tryCatch(.dshpc_system2(contract$kubectl,
    .backend_kubectl_args(settings, c("apply", "-f", "-", "-o", "name")),
    input = manifest_json, stdout = TRUE, stderr = TRUE),
    error = function(e) stop("kubectl apply failed: ",
      "control command failed", call. = FALSE))
  status <- attr(out, "status")
  if (!is.null(status) && !identical(as.integer(status), 0L)) {
    stop("kubectl apply control command failed.", call. = FALSE)
  }
  .backend_parse_kubernetes_apply(out, job_name)
}

#' @keywords internal
.backend_kubernetes_image <- function(prepared, settings = .dshpc_settings()) {
  cfg <- prepared$runner_config %||% list()
  container <- cfg$container %||% list()
  image <- container$image %||% cfg$image %||% cfg$container_image %||%
    settings$kubernetes_image %||% ""
  as.character(image %||% "")[1]
}

#' @keywords internal
.backend_kubernetes_script_prepared <- function(prepared) {
  out <- prepared
  cfg <- out$runner_config %||% list()
  cfg$container <- NULL
  cfg$image <- NULL
  cfg$container_image <- NULL
  cfg$container_command <- NULL
  cfg$container_args_template <- NULL
  out$runner_config <- cfg
  out
}

#' @keywords internal
.backend_kubernetes_job_manifest <- function(job_name, job_id, step_index,
                                             step, prepared, image, contract,
                                             settings = .dshpc_settings()) {
  labels <- .backend_kubernetes_labels(job_id, step_index)
  annotations <- stats::setNames(list(
    job_id,
    as.character(step_index),
    as.character(step$runner %||% "")),
    c("dshpc/job-id", "dshpc/step-index", "dshpc/runner"))
  profile <- .scheduler_runner_profile(step$runner, settings)
  gpu_request <- .backend_gpu_request(profile, settings)

  mounts <- .backend_job_mounts(prepared, settings)
  backend_home <- .backend_map_path(.dshpc_home(must_exist = FALSE), "local_to_backend", settings)
  volume_mounts <- lapply(seq_len(nrow(mounts)), function(i) {
    source <- mounts$source[[i]]
    if (!startsWith(source, paste0(backend_home, "/")))
      stop("Kubernetes input/output must lie under the configured job PVC root.", call. = FALSE)
    list(name = "job-artifacts", mountPath = mounts$target[[i]],
      subPath = substring(source, nchar(backend_home) + 2L),
      readOnly = mounts$read_only[[i]])
  })
  volume_mounts <- c(volume_mounts, list(list(name = "scratch", mountPath = "/tmp")))
  prepared <- .backend_container_environment(prepared)
  container <- list(
    name = "runner", image = image,
    imagePullPolicy = contract$image_pull_policy,
    workingDir = prepared$output_dir,
    # Fixed supervisor text never interpolates runner arguments or parameters.
    # The payload is passed as separate positional argv, with streams discarded.
    command = list("/bin/sh", "-c"),
    args = c(list('exec "$@" >/dev/null 2>&1', "dshpc-runner", prepared$command),
      as.list(prepared$args)),
    env = .backend_kubernetes_env(prepared$env_vars),
    resources = .backend_kubernetes_resources(profile, gpu_request),
    securityContext = list(allowPrivilegeEscalation = FALSE,
      readOnlyRootFilesystem = TRUE, capabilities = list(drop = list("ALL"))),
    volumeMounts = volume_mounts)
  if (!nzchar(container$imagePullPolicy)) container$imagePullPolicy <- NULL
  pod_spec <- list(
    restartPolicy = "Never", automountServiceAccountToken = FALSE,
    enableServiceLinks = FALSE,
    securityContext = list(runAsNonRoot = TRUE,
      runAsUser = settings$kubernetes_run_as_user %||% 65532L,
      runAsGroup = settings$kubernetes_run_as_group %||% 65532L,
      fsGroup = settings$kubernetes_run_as_group %||% 65532L,
      seccompProfile = list(type = "RuntimeDefault")),
    containers = list(container),
    volumes = list(list(name = "job-artifacts",
      persistentVolumeClaim = list(claimName = contract$pvc)),
      list(name = "scratch", emptyDir = list(medium = "Memory", sizeLimit = "64Mi"))))
  if (nzchar(contract$service_account)) {
    pod_spec$serviceAccountName <- contract$service_account
  }

  spec <- list(
    activeDeadlineSeconds = as.integer(settings$default_timeout_secs %||% 86400L),
    backoffLimit = contract$backoff_limit,
    template = list(
      metadata = list(labels = labels, annotations = annotations),
      spec = pod_spec))
  if (is.finite(contract$ttl_seconds_after_finished)) {
    spec$ttlSecondsAfterFinished <- as.integer(
      contract$ttl_seconds_after_finished)
  }

  .backend_drop_nulls(list(
    apiVersion = "batch/v1",
    kind = "Job",
    metadata = list(name = job_name, labels = labels,
      annotations = annotations),
    spec = spec))
}

.backend_kubernetes_network_policy <- function(job_name, job_id, step_index) {
  list(apiVersion = "networking.k8s.io/v1", kind = "NetworkPolicy",
    metadata = list(name = paste0(job_name, "-deny-network")),
    spec = list(podSelector = list(matchLabels = .backend_kubernetes_labels(job_id, step_index)),
      policyTypes = list("Ingress", "Egress"), ingress = list(), egress = list()))
}

#' @keywords internal
.backend_kubernetes_labels <- function(job_id, step_index) {
  stats::setNames(list(
    "dshpc",
    "artifact-runner",
    .backend_kubernetes_label_value(job_id),
    as.character(step_index)),
    c("app.kubernetes.io/name", "app.kubernetes.io/component",
      "dshpc.job-id", "dshpc.step-index"))
}

#' @keywords internal
.backend_kubernetes_env <- function(env) {
  nms <- names(env)
  keep <- !is.na(nms) & nzchar(nms) &
    grepl("^[A-Za-z_][A-Za-z0-9_]*$", nms)
  if (!any(keep)) return(list())
  env <- env[keep]
  env <- env[!duplicated(names(env), fromLast = TRUE)]
  lapply(seq_along(env), function(i) {
    value <- as.character(env[[i]])
    if (is.na(value)) value <- ""
    list(name = names(env)[i], value = value)
  })
}

#' @keywords internal
.backend_kubernetes_resources <- function(profile, gpu_request) {
  cpu <- suppressWarnings(as.integer(profile$cpu_slots %||% 1L))
  memory <- suppressWarnings(as.integer(profile$memory_mb %||% 1L))
  if (!is.finite(cpu) || cpu < 1L) cpu <- 1L
  if (!is.finite(memory) || memory < 1L) memory <- 1L
  requests <- list(cpu = as.character(cpu), memory = paste0(memory, "Mi"))
  limits <- list(memory = paste0(memory, "Mi"))

  gpu_n <- suppressWarnings(as.integer(gpu_request$requested %||% 0L))
  if (is.finite(gpu_n) && gpu_n > 0L) {
    gpu <- stats::setNames(list(as.character(gpu_n)), "nvidia.com/gpu")
    requests <- c(requests, gpu)
    limits <- c(limits, gpu)
  }
  list(requests = requests, limits = limits)
}

#' @keywords internal
.backend_kubernetes_job_name <- function(job_id, step_index) {
  hash <- .backend_short_hash(paste(job_id, step_index, sep = ":"))
  base <- paste0("dshpc-", .backend_dns_label(job_id),
    "-s", sprintf("%03d", as.integer(step_index)))
  max_base <- 63L - nchar(hash) - 1L
  if (nchar(base) > max_base) base <- substr(base, 1L, max_base)
  base <- sub("-+$", "", base)
  paste(base, hash, sep = "-")
}

#' @keywords internal
.backend_dns_label <- function(x) {
  x <- tolower(as.character(x %||% "job")[1])
  x <- gsub("[^a-z0-9-]+", "-", x)
  x <- gsub("-+", "-", x)
  x <- gsub("^-|-$", "", x)
  if (!nzchar(x)) x <- "job"
  x
}

#' @keywords internal
.backend_kubernetes_label_value <- function(x) {
  value <- .backend_dns_label(x)
  if (nchar(value) > 63L) value <- substr(value, 1L, 63L)
  sub("-+$", "", value)
}

#' @keywords internal
.backend_short_hash <- function(x) {
  bytes <- as.integer(charToRaw(paste(as.character(x), collapse = "|")))
  h <- 5381
  for (b in bytes) h <- (h * 33 + b) %% 16777216
  sprintf("%06x", as.integer(h))
}

#' @keywords internal
.backend_parse_kubernetes_apply <- function(lines, fallback) {
  lines <- trimws(lines[nzchar(trimws(lines))])
  if (length(lines) == 0) return(fallback)
  token <- strsplit(lines[1], "[[:space:]]+")[[1]][1]
  id <- sub("^.*/", "", token)
  if (nzchar(id)) id else fallback
}

#' @keywords internal
.backend_drop_nulls <- function(x) {
  if (!is.list(x) || inherits(x, "data.frame")) return(x)
  x <- lapply(x, .backend_drop_nulls)
  x[!vapply(x, is.null, logical(1))]
}

#' @keywords internal
.backend_step_status <- function(backend, external_id, step_dir,
                                 settings = .dshpc_settings()) {
  backend <- tolower(as.character(backend %||% "")[1])
  if (identical(backend, "slurm"))
    return(.backend_status_slurm(external_id, step_dir, settings))
  if (identical(backend, "kubernetes"))
    return(.backend_status_kubernetes(external_id, step_dir, settings))
  if (identical(backend, "external"))
    return(.backend_status_external(external_id, step_dir, settings))
  list(state = "failed", exit_code = 1L,
       reason = paste0("unsupported_external_backend:", backend))
}

#' @keywords internal
.backend_status_slurm <- function(external_id, step_dir,
                                  settings = .dshpc_settings()) {
  squeue <- .backend_resolve_cmd(settings$slurm_squeue, "squeue")
  if (nzchar(squeue)) {
    out <- tryCatch(.dshpc_system2(squeue, c("-h", "-j", external_id, "-o", "%T"),
      stdout = TRUE, stderr = FALSE), error = function(e) character(0))
    out <- trimws(out[nzchar(trimws(out))])
    if (length(out) > 0) {
      state <- toupper(out[1])
      if (state %in% c("PENDING", "RUNNING", "CONFIGURING", "COMPLETING"))
        return(list(state = "running", external_state = state, exit_code = NA_integer_))
    }
  }

  sacct <- .backend_resolve_cmd(settings$slurm_sacct, "sacct")
  if (nzchar(sacct)) {
    out <- tryCatch(.dshpc_system2(sacct,
      c("-n", "-P", "-j", external_id, "--format=State,ExitCode", "-X"),
      stdout = TRUE, stderr = FALSE), error = function(e) character(0))
    parsed <- .backend_parse_slurm_sacct(out)
    if (!is.null(parsed)) return(parsed)
  }

  exit_file <- file.path(step_dir, "exit_code")
  if (file.exists(exit_file)) {
    code <- tryCatch(as.integer(readLines(exit_file, n = 1, warn = FALSE)),
      error = function(e) NA_integer_)
    if (identical(as.integer(code), 0L))
      return(list(state = "succeeded", external_state = "LOCAL_EXIT_FILE",
                  exit_code = 0L))
    if (!is.na(code))
      return(list(state = "failed", external_state = "LOCAL_EXIT_FILE",
                  exit_code = as.integer(code)))
  }
  list(state = "running", external_state = "UNKNOWN", exit_code = NA_integer_)
}

#' @keywords internal
.backend_parse_slurm_sacct <- function(lines) {
  lines <- trimws(lines[nzchar(trimws(lines))])
  if (length(lines) == 0) return(NULL)
  fields <- strsplit(lines[1], "|", fixed = TRUE)[[1]]
  state <- toupper(fields[1] %||% "")
  exit_field <- fields[2] %||% "1:0"
  exit_code <- suppressWarnings(as.integer(strsplit(exit_field, ":", fixed = TRUE)[[1]][1]))
  if (is.na(exit_code)) exit_code <- if (identical(state, "COMPLETED")) 0L else 1L
  if (identical(state, "COMPLETED") && identical(exit_code, 0L))
    return(list(state = "succeeded", external_state = state, exit_code = 0L))
  if (state %in% c("PENDING", "RUNNING", "CONFIGURING", "COMPLETING"))
    return(list(state = "running", external_state = state, exit_code = NA_integer_))
  if (identical(exit_code, 0L)) exit_code <- 1L
  list(state = "failed", external_state = state, exit_code = exit_code)
}

#' @keywords internal
.backend_status_kubernetes <- function(external_id, step_dir,
                                       settings = .dshpc_settings()) {
  contract <- .backend_kubernetes_contract(settings)
  if (!nzchar(contract$kubectl)) {
    local <- .backend_status_from_exit_file(step_dir, "LOCAL_EXIT_FILE")
    if (!is.null(local)) return(local)
    return(list(state = "running", external_state = "STATUS_UNKNOWN",
      exit_code = NA_integer_, reason = "kubectl_not_found"))
  }

  out <- tryCatch(suppressWarnings(.dshpc_system2(contract$kubectl,
    .backend_kubectl_args(settings, c("get", "job", external_id, "-o", "json")),
    stdout = TRUE, stderr = TRUE)), error = function(e)
      structure(paste("STATUS_ERROR", conditionMessage(e)), status = 127L))
  code <- attr(out, "status") %||% 0L
  if (!identical(as.integer(code), 0L)) {
    local <- .backend_status_from_exit_file(step_dir, "LOCAL_EXIT_FILE")
    if (!is.null(local)) return(local)
    return(list(state = "running", external_state = "STATUS_UNKNOWN",
      exit_code = NA_integer_, reason = "control_command_failed"))
  }

  parsed <- tryCatch(jsonlite::fromJSON(paste(out, collapse = "\n"),
    simplifyVector = FALSE), error = function(e) NULL)
  if (!is.list(parsed)) {
    local <- .backend_status_from_exit_file(step_dir, "LOCAL_EXIT_FILE")
    if (!is.null(local)) return(local)
    return(list(state = "running", external_state = "STATUS_UNKNOWN",
      exit_code = NA_integer_, reason = "kubectl_json_parse_failed"))
  }

  conditions <- parsed$status$conditions %||% list()
  for (condition in conditions) {
    ctype <- toupper(as.character(condition$type %||% "")[1])
    cstatus <- toupper(as.character(condition$status %||% "")[1])
    if (!identical(cstatus, "TRUE")) next
    if (identical(ctype, "COMPLETE")) {
      local <- .backend_status_from_exit_file(step_dir, ctype)
      if (!is.null(local)) return(local)
      return(list(state = "succeeded", external_state = ctype, exit_code = 0L))
    }
    if (identical(ctype, "FAILED")) {
      local <- .backend_status_from_exit_file(step_dir, ctype)
      if (!is.null(local)) return(local)
      return(list(state = "failed", external_state = ctype, exit_code = 1L))
    }
  }

  local <- .backend_status_from_exit_file(step_dir, "LOCAL_EXIT_FILE")
  if (!is.null(local)) return(local)

  status <- parsed$status %||% list()
  succeeded <- .backend_first_integer(status$succeeded %||% NA_integer_)
  failed <- .backend_first_integer(status$failed %||% NA_integer_)
  active <- .backend_first_integer(status$active %||% NA_integer_)
  if (is.finite(succeeded) && succeeded > 0L) {
    return(list(state = "succeeded", external_state = "SUCCEEDED",
      exit_code = 0L))
  }
  if (is.finite(failed) && failed > 0L &&
      (!is.finite(active) || active <= 0L)) {
    return(list(state = "failed", external_state = "FAILED", exit_code = 1L))
  }
  external_state <- if (is.finite(active) && active > 0L) "ACTIVE" else "PENDING"
  list(state = "running", external_state = external_state,
    exit_code = NA_integer_)
}

#' @keywords internal
.backend_status_from_exit_file <- function(step_dir,
                                           external_state = "LOCAL_EXIT_FILE") {
  exit_file <- file.path(step_dir, "exit_code")
  if (!file.exists(exit_file)) return(NULL)
  line <- tryCatch(readLines(exit_file, n = 1, warn = FALSE),
    error = function(e) NA_character_)
  code <- suppressWarnings(as.integer(line[1]))
  if (is.na(code)) return(NULL)
  if (identical(as.integer(code), 0L)) {
    return(list(state = "succeeded", external_state = external_state,
      exit_code = 0L))
  }
  list(state = "failed", external_state = external_state,
    exit_code = as.integer(code))
}

#' @keywords internal
.backend_status_external <- function(external_id, step_dir,
                                     settings = .dshpc_settings()) {
  if (!.backend_valid_external_id(external_id)) {
    return(list(state = "running", external_state = "STATUS_UNKNOWN",
      exit_code = NA_integer_, reason = "invalid_external_id"))
  }
  status <- .backend_command_parts(settings$external_status_cmd)
  if (!nzchar(status$command))
    return(list(state = "running", external_state = "STATUS_UNKNOWN",
      exit_code = NA_integer_, reason = "external_status_not_configured"))
  backend_step_dir <- .backend_map_path(step_dir, "local_to_backend", settings)
  env <- c(DSHPC_EXTERNAL_ID = external_id,
    DSHPC_STEP_DIR = backend_step_dir,
    DSHPC_LOCAL_STEP_DIR = step_dir, .backend_control_environment(settings))
  stderr_path <- tempfile("dshpc_external_status_stderr_")
  on.exit(unlink(stderr_path, force = TRUE), add = TRUE)
  out <- tryCatch(suppressWarnings(.dshpc_system2(status$command,
    c(status$args, external_id), stdout = TRUE, stderr = stderr_path,
    env = .backend_env(env), timeout = settings$backend_command_timeout_secs %||% 10)), error = function(e)
      structure(paste("STATUS_ERROR", conditionMessage(e)), status = 127L))
  code <- attr(out, "status") %||% 0L
  if (!identical(as.integer(code), 0L)) {
    stderr <- if (file.exists(stderr_path)) {
      tryCatch(readLines(stderr_path, warn = FALSE), error = function(e) character(0))
    } else character(0)
    return(list(state = "running", external_state = "STATUS_UNKNOWN",
      exit_code = NA_integer_, reason = "control_command_failed"))
  }
  if (length(out) != 1L ||
      !isTRUE(grepl(paste0("^(SUCCEEDED|SUCCESS|COMPLETED|DONE|PENDING|RUNNING|",
        "QUEUED|SUBMITTED|FAILED|CANCELLED)([[:space:]]+-?[0-9]+)?$"),
        out[1], ignore.case = TRUE))) {
    return(list(state = "running", external_state = "STATUS_UNKNOWN",
      exit_code = NA_integer_, reason = "external_status_invalid"))
  }
  .backend_parse_external_status(out[1])
}

#' @keywords internal
.backend_parse_external_status <- function(line) {
  parts <- strsplit(trimws(line), "[[:space:]]+")[[1]]
  state <- toupper(parts[1] %||% "")
  if (is.na(state) || !nzchar(state)) state <- "FAILED"
  exit_code <- suppressWarnings(as.integer(parts[2] %||% NA_character_))
  if (state %in% c("SUCCEEDED", "SUCCESS", "COMPLETED", "DONE"))
    return(list(state = "succeeded", external_state = state,
                exit_code = ifelse(is.na(exit_code), 0L, exit_code)))
  if (state %in% c("PENDING", "RUNNING", "QUEUED", "SUBMITTED"))
    return(list(state = "running", external_state = state, exit_code = NA_integer_))
  list(state = "failed", external_state = state %||% "FAILED",
       exit_code = ifelse(is.na(exit_code), 1L, exit_code))
}

#' @keywords internal
.backend_cancel_step <- function(backend, external_id, settings = .dshpc_settings()) {
  backend <- tolower(as.character(backend %||% "")[1])
  if (identical(backend, "slurm")) {
    scancel <- .backend_resolve_cmd(settings$slurm_scancel, "scancel")
    return(invisible(.backend_cancel_command(scancel, external_id)))
  }
  if (identical(backend, "external")) {
    if (!.backend_valid_external_id(external_id)) return(invisible(FALSE))
    cancel <- .backend_command_parts(settings$external_cancel_cmd)
    return(invisible(.backend_cancel_command(cancel$command,
      c(cancel$args, external_id),
      env = .backend_env(c(DSHPC_EXTERNAL_ID = external_id,
        .backend_control_environment(settings))),
      timeout = settings$backend_command_timeout_secs %||% 10)))
  }
  if (identical(backend, "kubernetes")) {
    kubectl <- .backend_kubernetes_contract(settings)$kubectl
    return(invisible(.backend_cancel_command(kubectl,
      .backend_kubectl_args(settings,
        c("delete", "job", external_id, "--ignore-not-found=true",
          "--wait=false")))))
  }
  invisible(FALSE)
}

#' Run a backend cancellation command and report whether it accepted the request
#' @keywords internal
.backend_cancel_command <- function(command, args, env = character(0),
                                    timeout = .dshpc_option("backend_command_timeout_secs", 10)) {
  if (is.null(command) || length(command) != 1L || is.na(command) ||
      !nzchar(command)) return(FALSE)
  out <- tryCatch(suppressWarnings(.dshpc_system2(command, args,
    stdout = TRUE, stderr = TRUE, env = env, timeout = timeout)), error = function(e) NULL)
  if (is.null(out)) return(FALSE)
  status <- attr(out, "status") %||% 0L
  identical(as.integer(status), 0L)
}

# Wrapper child processes share the controller's bounds; wrappers never receive
# arbitrary session environment variables or scheduler credentials.
.backend_control_environment <- function(settings = .dshpc_settings()) {
  c(DSHPC_BACKEND_COMMAND_TIMEOUT_SECS = as.character(settings$backend_command_timeout_secs %||% 10),
    DSHPC_BACKEND_MAX_OUTPUT_BYTES = as.character(settings$backend_max_output_bytes %||% 65536L))
}

#' @keywords internal
.backend_env <- function(x) {
  nms <- names(x)
  keep <- !is.na(nms) & nzchar(nms)
  paste0(nms[keep], "=", as.character(x[keep]))
}

#' @keywords internal
.backend_write_step_script <- function(path, prepared, settings = .dshpc_settings()) {
  env <- prepared$env_vars
  env_names <- names(env)
  keep <- !is.na(env_names) & nzchar(env_names)
  env <- env[keep]
  exports <- if (length(env) > 0) {
    vapply(names(env), function(nm) {
      paste0("export ", nm, "=", shQuote(as.character(env[[nm]])))
    }, character(1))
  } else character(0)
  command <- .backend_step_command(prepared, settings)
  clean_assignments <- vapply(names(env), function(nm) {
    shQuote(paste0(nm, "=", as.character(env[[nm]])))
  }, character(1))
  clean_exec <- paste(c(
    "  exec /usr/bin/env -i",
    clean_assignments,
    "DSHPC_RUNTIME_ENV_INITIALIZED=1",
    "/bin/sh \"$0\" \"$@\""), collapse = " ")
  lines <- c(
    "#!/bin/sh",
    "umask 007",
    "if [ \"${DSHPC_RUNTIME_ENV_INITIALIZED:-}\" != \"1\" ]; then",
    clean_exec,
    "fi",
    "unset DSHPC_RUNTIME_ENV_INITIALIZED",
    "set -u",
    paste0("cd ", shQuote(prepared$step_dir %||% dirname(path))),
    paste0("mkdir -p ", shQuote(prepared$output_dir)),
    exports,
    "write_exit_code() {",
    "  printf '%s\\n' \"$1\" > exit_code.tmp",
    "  mv exit_code.tmp exit_code",
    "}",
    c("(", command, ") > /dev/null 2>&1"),
    "status=$?",
    "write_exit_code \"$status\"",
    "exit \"$status\"")
  .dshpc_with_private_umask(writeLines(lines, path))
  tryCatch(Sys.chmod(path, "0770", use_umask = FALSE),
           error = function(e) NULL)
  path
}

#' @keywords internal
.backend_step_command <- function(prepared, settings = .dshpc_settings()) {
  container <- .backend_runner_container(prepared$runner_config, settings)
  if (is.null(container))
    return(paste(c(shQuote(prepared$command), shQuote(prepared$args)),
      collapse = " "))

  runtime <- container$runtime
  if (!nzchar(runtime$command)) {
    return(paste0("echo ", shQuote(paste0("Container runtime '",
      runtime$name, "' is not available")), " >&2; exit 127"))
  }

  if (runtime$name %in% c("docker", "podman"))
    return(.backend_docker_like_command(runtime, container, prepared, settings))
  if (runtime$name %in% c("apptainer", "singularity"))
    return(.backend_apptainer_command(runtime, container, prepared, settings))

  paste0("echo ", shQuote(paste0("Unsupported container runtime: ",
    runtime$name)), " >&2; exit 127")
}

#' @keywords internal
# Return admitted per-job paths only. No DB, registry, sibling job or supervisor
# credential directory is ever mounted inside an artifact runner.
.backend_job_mounts <- function(prepared, settings = .dshpc_settings()) {
  output <- prepared$local_output_dir %||% prepared$output_dir
  inputs <- unique(c(prepared$local_input_dir %||% prepared$input_dir,
    prepared$local_request_dir %||% prepared$request_dir))
  inputs <- inputs[!is.na(inputs) & nzchar(inputs)]
  paths <- c(inputs, output)
  if (!length(paths) || is.null(output)) stop("Per-job mounts are unavailable.", call. = FALSE)
  job_id <- unname(prepared$env_vars["DSHPC_JOB_ID"])
  if (length(job_id) != 1L || is.na(job_id)) job_id <- ""
  if (!nzchar(job_id)) {
    root <- paste0(.dshpc_home(must_exist = FALSE), "/artifacts/")
    if (!startsWith(output, root)) stop("Mount is outside job artifacts.", call. = FALSE)
    job_id <- strsplit(substring(output, nchar(root) + 1L), "/", fixed = TRUE)[[1L]][[1L]]
  }
  for (path in paths) {
    if (!startsWith(path, "/") || grepl("[:,\\\r\n]", path))
      stop("Mount path is not a safe absolute path.", call. = FALSE)
    .dshpc_validate_job_artifact_path(path, job_id, check_tree = TRUE)
  }
  if (any(vapply(inputs, function(path)
      identical(path, output) || startsWith(output, paste0(path, "/")) ||
      startsWith(path, paste0(output, "/")), logical(1))))
    stop("Input mounts must not overlap writable output.", call. = FALSE)
  paths <- unique(paths)
  mapped <- .backend_map_path(paths, "local_to_backend", settings)
  mapped_home <- .backend_map_path(.dshpc_home(must_exist = FALSE),
    "local_to_backend", settings)
  expected_root <- paste0(sub("/+$", "", mapped_home), "/artifacts/", job_id, "/")
  if (any(!startsWith(mapped, "/") | grepl("[:,\\\\\r\n]", mapped) |
      grepl("(^|/)\\.\\.?(/|$)", mapped) | !startsWith(mapped, expected_root)))
    stop("Backend mapping broadens the admitted job mount boundary.", call. = FALSE)
  data.frame(source = mapped, target = mapped, read_only = paths != output,
    stringsAsFactors = FALSE)
}

.backend_container_environment <- function(prepared) {
  out <- prepared
  # Scratch is ephemeral and scoped to this container. Persisted output is the
  # only writable data-node mount; inherited HOME never reveals controller data.
  for (nm in intersect(names(out$env_vars), c("HOME", "TMPDIR", "TMP", "TEMP")))
    out$env_vars[[nm]] <- "/tmp"
  out
}

.backend_container_extra <- function(extra, runtime) {
  extra <- as.character(extra %||% character())
  if (length(extra)) stop("Container extra_args are disabled; use typed resource/network settings.", call. = FALSE)
  extra
}

#' @keywords internal
.backend_container_env_args <- function(prepared, flag = "--env") {
  env <- prepared$env_vars
  nms <- names(env)
  keep <- !is.na(nms) & nzchar(nms)
  nms <- unique(nms[keep])
  if (length(nms) == 0) return(character(0))
  as.vector(rbind(flag, nms))
}

#' @keywords internal
.backend_container_gpu_lines <- function(runtime_name) {
  if (identical(runtime_name, "docker")) {
    return(c(
      "gpu_args=\"\"",
      "if [ \"${DSHPC_GPUS_REQUIRED:-0}\" -gt 0 ]; then",
      "  gpu_args=\"--gpus ${DSHPC_GPUS_REQUIRED}\"",
      "elif [ \"${DSHPC_GPUS_REQUESTED:-0}\" -gt 0 ] && { command -v nvidia-smi >/dev/null 2>&1 || [ \"${DSHPC_FORCE_CONTAINER_GPU:-0}\" = \"1\" ]; }; then",
      "  gpu_args=\"--gpus ${DSHPC_GPUS_REQUESTED}\"",
      "fi"))
  }
  if (runtime_name %in% c("apptainer", "singularity")) {
    return(c(
      "gpu_args=\"\"",
      "if [ \"${DSHPC_GPUS_REQUIRED:-0}\" -gt 0 ]; then",
      "  gpu_args=\"--nv\"",
      "elif [ \"${DSHPC_GPUS_REQUESTED:-0}\" -gt 0 ] && { command -v nvidia-smi >/dev/null 2>&1 || [ \"${DSHPC_FORCE_CONTAINER_GPU:-0}\" = \"1\" ]; }; then",
      "  gpu_args=\"--nv\"",
      "fi"))
  }
  "gpu_args=\"\""
}

#' @keywords internal
.backend_docker_like_command <- function(runtime, container, prepared,
                                         settings = .dshpc_settings()) {
  mounts <- .backend_job_mounts(prepared, settings)
  workdir <- container$workdir %||% prepared$output_dir
  network <- as.character(settings$container_network %||% "none")[1]
  pull <- tolower(as.character(container$pull %||% "missing")[1])
  extra <- .backend_container_extra(container$extra_args, runtime$name)
  prepared <- .backend_container_environment(prepared)
  env_args <- unlist(lapply(names(prepared$env_vars), function(nm)
    c("--env", paste0(nm, "=", prepared$env_vars[[nm]]))), use.names = FALSE)
  ids <- list(uid = 65532L, gid = 65532L)
  if (isTRUE(settings$container_run_as_current_user)) {
    ids <- .backend_current_uid_gid()
    if (is.null(ids) || ids$uid <= 0L)
      stop("Container execution requires a non-root controller UID.", call. = FALSE)
  }
  user_args <- c("--user", paste(ids$uid, ids$gid, sep = ":"))
  run_args <- c("run", "--rm", "--read-only", "--cap-drop=ALL",
    "--security-opt=no-new-privileges", "--pids-limit", "256", "--tmpfs", "/tmp:rw,noexec,nosuid,size=64m", "$gpu_args")
  if (nzchar(network)) run_args <- c(run_args, "--network", network)
  run_args <- c(run_args, user_args, extra,
    unlist(lapply(seq_len(nrow(mounts)), function(i) c("-v", paste0(
      mounts$source[[i]], ":", mounts$target[[i]], if (mounts$read_only[[i]]) ":ro" else ":rw"))), use.names = FALSE),
    "-w", workdir,
    env_args,
    "--entrypoint", prepared$command,
    container$image,
    prepared$args)
  pull_lines <- character(0)
  deadline <- .dshpc_parse_option("backend_pull_timeout_secs", settings$backend_pull_timeout_secs %||% 120)
  timeout_bin <- Sys.which("timeout")
  if (pull != "never" && !nzchar(timeout_bin))
    stop("Bounded container image acquisition requires timeout(1).", call. = FALSE)
  bounded <- paste(shQuote(timeout_bin), "--kill-after=5", shQuote(as.character(deadline)), shQuote(runtime$command))
  if (identical(pull, "always")) {
    pull_lines <- paste(bounded, "pull", shQuote(container$image), "|| exit $?")
  } else if (identical(pull, "missing")) {
    pull_lines <- paste0("if ! ", bounded, " image inspect ",
      shQuote(container$image), " >/dev/null 2>&1; then ",
      bounded, " pull ", shQuote(container$image), " || exit $?; fi")
  }
  if (!nzchar(timeout_bin)) stop("Container execution requires timeout(1).", call. = FALSE)
  run_deadline <- min(settings$default_timeout_secs %||% 86400,
    prepared$runner_config$timeout_secs %||% 86400)
  name <- paste0("dshpc-", substr(digest::digest(prepared$output_dir, algo = "sha256"), 1L, 24L))
  run_args <- append(run_args, c("--name", name, "--stop-timeout", "2"), after = 2L)
  cleanup <- paste(shQuote(timeout_bin), "--kill-after=2",
    shQuote(as.character(settings$backend_command_timeout_secs %||% 10)),
    shQuote(runtime$command), "rm --force", shQuote(name), ">/dev/null 2>&1 || true")
  paste(c(pull_lines, paste0("cleanup_container() { ", cleanup, "; }"),
    "trap cleanup_container EXIT", .backend_container_gpu_lines(runtime$name),
    .backend_shell_join(c(timeout_bin, "--kill-after=5", as.character(run_deadline),
      runtime$command, run_args), raw = "$gpu_args")), collapse = "\n")
}

#' @keywords internal
.backend_current_uid_gid <- function() {
  id <- Sys.which("id")
  if (!nzchar(id)) return(NULL)
  uid <- suppressWarnings(as.integer(.dshpc_system2(id, "-u", stdout = TRUE, stderr = FALSE)[1]))
  gid <- suppressWarnings(as.integer(.dshpc_system2(id, "-g", stdout = TRUE, stderr = FALSE)[1]))
  if (!is.finite(uid) || !is.finite(gid)) return(NULL)
  list(uid = uid, gid = gid)
}

#' @keywords internal
.backend_apptainer_command <- function(runtime, container, prepared,
                                       settings = .dshpc_settings()) {
  mounts <- .backend_job_mounts(prepared, settings)
  workdir <- container$workdir %||% prepared$output_dir
  extra <- .backend_container_extra(container$extra_args, runtime$name)
  isolated <- identical(as.character(settings$container_network %||% "none")[1],
                        "none")
  if (isolated && any(grepl("^--net($|=|work|ns-path)|^-n($|=)", extra))) {
    stop("container_network='none' cannot be overridden by Apptainer/Singularity network arguments.",
         call. = FALSE)
  }
  isolation_args <- c("--containall", if (isolated) c("--net", "--network", "none"))
  prepared <- .backend_container_environment(prepared)
  payload <- c(prepared$command, prepared$args)
  if (isolated) {
    # --containall cleans the environment. Pass admitted values as literal env
    # arguments after verification, without runtime environment interpolation.
    env <- prepared$env_vars
    keep <- !is.na(names(env)) & nzchar(names(env))
    assignments <- if (any(keep))
      paste0(names(env)[keep], "=", as.character(env[keep])) else character(0)
    payload <- c("/bin/sh", "-c", .backend_apptainer_network_guard(),
      "dshpc-network-guard", '"$dshpc_host_netns"',
      "/usr/bin/env", assignments, payload)
  }
  exec_args <- c("exec", "$gpu_args", extra, isolation_args,
    "--no-home", "--no-mount", "hostfs,cwd,bind-paths", "--cleanenv",
    "--no-eval", "--no-privs", "--drop-caps", "ALL",
    unlist(lapply(seq_len(nrow(mounts)), function(i) c("--bind", paste0(
      mounts$source[[i]], ":", mounts$target[[i]], if (mounts$read_only[[i]]) ":ro" else ":rw"))), use.names = FALSE),
    "--pwd", workdir,
    container$image,
    payload)
  timeout_bin <- Sys.which("timeout")
  if (!nzchar(timeout_bin)) stop("Container execution requires timeout(1).", call. = FALSE)
  run_deadline <- min(settings$default_timeout_secs %||% 86400,
    prepared$runner_config$timeout_secs %||% 86400)
  command <- .backend_shell_join(c(timeout_bin, "--kill-after=5",
    as.character(run_deadline), runtime$command, exec_args),
    raw = c("$gpu_args", if (isolated) '"$dshpc_host_netns"'))
  lines <- c(.backend_container_gpu_lines(runtime$name), command)
  if (isolated) {
    failure <- paste0("dsHPC: Apptainer/Singularity execution requires network isolation; ",
      "enable permitted user/network namespaces or an administrator-approved setuid runtime. ",
      "The image must provide /bin/sh, readlink, /usr/bin/env and Linux procfs. ",
      "No network-enabled fallback was attempted.")
    lines <- c("(",
      paste0("dshpc_isolation_error() { printf '%s\\n' ", shQuote(failure), " >&2; }"),
      "dshpc_host_netns=$(readlink /proc/self/ns/net) || { dshpc_isolation_error; exit 125; }",
      "[ -n \"$dshpc_host_netns\" ] || { dshpc_isolation_error; exit 125; }",
      lines,
      "dshpc_container_status=$?",
      "if [ \"$dshpc_container_status\" -ne 0 ]; then dshpc_isolation_error; fi",
      "exit \"$dshpc_container_status\"",
      ")")
  }
  paste(lines, collapse = "\n")
}

#' Verify isolation in the same container invocation that executes the runner
#' @keywords internal
.backend_apptainer_network_guard <- function() {
  paste(c(
    "fail_isolation() {",
    "  printf '%s\\n' 'dsHPC: cannot verify container network isolation; refusing to execute runner.' >&2",
    "  exit 125",
    "}",
    "host_netns=$1",
    "shift",
    "container_netns=$(readlink /proc/self/ns/net) || fail_isolation",
    "[ -n \"$container_netns\" ] && [ \"$container_netns\" != \"$host_netns\" ] || fail_isolation",
    "[ -r /proc/net/dev ] || fail_isolation",
    "loopback_seen=0",
    "while IFS=: read -r interface counters; do",
    "  [ -n \"$counters\" ] || continue",
    "  interface=${interface#\"${interface%%[![:space:]]*}\"}",
    "  [ \"$interface\" = lo ] || fail_isolation",
    "  loopback_seen=1",
    "done < /proc/net/dev",
    "[ \"$loopback_seen\" = 1 ] || fail_isolation",
    "exec \"$@\""), collapse = "\n")
}

#' @keywords internal
.backend_shell_join <- function(args, raw = character(0)) {
  paste(vapply(as.character(args), function(x) {
    if (x %in% raw) x else shQuote(x)
  }, character(1)), collapse = " ")
}
