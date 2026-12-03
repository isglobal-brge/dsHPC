# Optional standard workflow engines behind the existing artifact contract.

#' Pin an installed workflow bundle
#'
#' Captures explicitly listed regular files. Domain packages ship the resulting
#' declaration with their runner; changed files fail at staging and execution.
#' This helper does not install software or grant access to data.
#' @param directory Installed, administrator-controlled bundle directory.
#' @param files Relative file names comprising the complete workflow source.
#' @return A pinned bundle for [ds_pipeline_runner()].
#' @export
ds_pipeline_bundle <- function(directory, files) {
  if (!is.character(directory) || length(directory) != 1L || is.na(directory) ||
      !dir.exists(directory) || .dshpc_path_is_symlink(directory))
    stop("Pipeline bundle directory is unavailable.", call. = FALSE)
  if (!is.character(files) || !length(files) || anyNA(files) ||
      anyDuplicated(files) || length(files) > 1024L)
    stop("Pipeline bundle requires 1 to 1024 distinct files.", call. = FALSE)
  lapply(files, .dshpc_pipeline_relative_file)
  directory <- normalizePath(directory, winslash = "/", mustWork = TRUE)
  files <- sort(files, method = "radix")
  sources <- vapply(file.path(directory, files), .sdk_regular_file, character(1))
  if (any(!startsWith(sources, paste0(directory, "/"))))
    stop("Pipeline bundle file escaped its directory.", call. = FALSE)
  .dshpc_assert_artifact_budget(unname(sources), "input")
  entries <- lapply(seq_along(files), function(i) list(file = files[[i]],
    sha256 = digest::digest(file = sources[[i]], algo = "sha256")))
  list(directory = directory, files = entries,
    sha256 = .dshpc_pipeline_bundle_digest(entries))
}

#' Declare a pinned Nextflow, Snakemake or MONAI Application Package runner
#'
#' Engines run locally inside the selected dsHPC execution unit, with all
#' dependencies preinstalled in a digest-pinned image. No workflow downloader,
#' nested scheduler, or nested container daemon is started by this adapter.
#' Network access defaults to denied and requires a capable container backend.
#' Registration and scientific authorization stay with trusted domain packages.
#' @param name Registry name.
#' @param kind One of nextflow, snakemake or monai.
#' @param version Exact engine version, or MAP application version for monai.
#' @param image Immutable OCI image reference ending in @sha256: followed by
#'   64 lowercase hexadecimal characters. Provision it before execution.
#' @param bundle Pinned workflow source from [ds_pipeline_bundle()]. A MAP bundle
#'   must include exported app.json and pkg.json manifests.
#' @param entrypoint Relative workflow entrypoint, or app.json for monai.
#' @param executable Absolute engine/application executable path inside image.
#' @param python Absolute Python 3 executable inside image for the static adapter.
#' @param map_args Approved static application argv for monai, matching app.json.
#' @param params,inputs,outputs Typed contracts as in [ds_runner()].
#' @param resources,timeout_secs Resource demands and bounded runtime.
#' @param network none (default) or site, an explicit domain opt-in to the site's
#'   configured network. Engine download/deployment features stay disabled.
#' @return An optional runner declaration for [register_dshpc_runner()].
#' @export
ds_pipeline_runner <- function(name, kind = c("nextflow", "snakemake", "monai"),
                               version, image, bundle, entrypoint,
                               executable, python = "/usr/bin/python3",
                               map_args = character(), params = list(),
                               inputs = list(), outputs = list(),
                               resources = list(memory_mb = 1024L, cpu_slots = 1L),
                               timeout_secs = 3600,
                               network = c("none", "site")) {
  kind <- match.arg(kind)
  network <- match.arg(network)
  .validate_runner_config(list(schema_version = 2L, name = name,
    command = python, args_template = .dshpc_pipeline_adapter_args(),
    protocol = "request_v1", params = params,
    allowed_params = names(params) %||% character(), inputs = inputs,
    outputs = outputs, resources = resources, timeout_secs = timeout_secs,
    container = list(image = image, pull = "never"),
    pipeline = list(kind = kind, version = version, executable = executable,
      bundle = bundle, entrypoint = entrypoint, map_args = map_args,
      network = network)))
}

.dshpc_pipeline_adapter_args <- function() c("{runner_dir}/pipeline_runner.py",
  "--manifest", "{input_dir}/.pipeline/manifest.json",
  "--request", "{request_file}", "--output", "{output_dir}")

.dshpc_pipeline_relative_file <- function(file) {
  .sdk_relative_file(file)
  if (!grepl("^[A-Za-z0-9_.\u002f-]+$", file))
    stop("Pipeline bundle filenames must use portable ASCII characters.", call. = FALSE)
  invisible(TRUE)
}

.dshpc_pipeline_digest <- function(value) is.character(value) &&
  length(value) == 1L && !is.na(value) && grepl("^[a-f0-9]{64}$", value)

.dshpc_pipeline_bundle_digest <- function(entries) {
  lines <- vapply(entries, function(entry) paste0(entry$sha256, " ", entry$file, "\n"), character(1))
  digest::digest(paste0(lines, collapse = ""), algo = "sha256", serialize = FALSE)
}

.dshpc_validate_pipeline_runner <- function(config) {
  pipeline <- config$pipeline
  if (is.null(pipeline)) return(config)
  .sdk_named_list(pipeline, "Pipeline runner")
  if (!setequal(names(pipeline), c("kind", "version", "executable", "bundle",
      "entrypoint", "map_args", "network")))
    stop("Invalid pipeline runner fields.", call. = FALSE)
  scalar <- function(x) is.character(x) && length(x) == 1L && !is.na(x) && nzchar(x)
  if (!scalar(pipeline$kind) || !pipeline$kind %in% c("nextflow", "snakemake", "monai"))
    stop("Unsupported pipeline runner kind.", call. = FALSE)
  if (!scalar(pipeline$version) ||
      !grepl("^[0-9]+\\.[0-9]+\\.[0-9]+([.-][A-Za-z0-9]+)*$", pipeline$version))
    stop("Pipeline runner requires an exact version.", call. = FALSE)
  for (executable in c(config$command, pipeline$executable)) {
    if (!scalar(executable) || !startsWith(executable, "/") ||
        grepl("[\r\n{}]|(^|/)\\.\\.?(/|$)", executable))
      stop("Pipeline executable requires an absolute static path.", call. = FALSE)
  }
  if (!identical(config$protocol, "request_v1") ||
      !identical(unname(config$args_template), .dshpc_pipeline_adapter_args()) ||
      any(vapply(config[c("container_command", "container_args_template")],
        function(value) !is.null(value), logical(1))))
    stop("Pipeline runners require the static request_v1 adapter.", call. = FALSE)
  container <- config$container
  if (!is.list(container) || !scalar(container$image) ||
      !grepl("^[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[a-f0-9]{64}$", container$image) ||
      !identical(container$pull, "never") ||
      length(setdiff(names(container), c("image", "pull", "runtime"))))
    stop("Pipeline runner requires a preinstalled digest-pinned image.", call. = FALSE)
  if (!scalar(pipeline$network) || !pipeline$network %in% c("none", "site"))
    stop("Invalid pipeline network policy.", call. = FALSE)
  bundle <- pipeline$bundle
  .sdk_named_list(bundle, "Pipeline bundle")
  if (!setequal(names(bundle), c("directory", "files", "sha256")) ||
      !scalar(bundle$directory) || !startsWith(bundle$directory, "/") ||
      grepl("[\r\n]|(^|/)\\.\\.?(/|$)", bundle$directory) ||
      !is.list(bundle$files) || !length(bundle$files) || length(bundle$files) > 1024L ||
      !.dshpc_pipeline_digest(bundle$sha256))
    stop("Invalid pinned pipeline bundle.", call. = FALSE)
  for (entry in bundle$files) {
    .sdk_named_list(entry, "Pipeline bundle entry")
    if (!setequal(names(entry), c("file", "sha256")) ||
        !.dshpc_pipeline_digest(entry$sha256))
      stop("Invalid pipeline bundle entry digest.", call. = FALSE)
    .dshpc_pipeline_relative_file(entry$file)
  }
  files <- vapply(bundle$files, `[[`, character(1), "file")
  if (anyDuplicated(files) || !identical(files, sort(files, method = "radix")) ||
      !identical(bundle$sha256, .dshpc_pipeline_bundle_digest(bundle$files)))
    stop("Pipeline bundle manifest checksum does not match.", call. = FALSE)
  .dshpc_pipeline_relative_file(pipeline$entrypoint)
  if (!pipeline$entrypoint %in% files)
    stop("Pipeline entrypoint is not in the pinned bundle.", call. = FALSE)
  if (is.list(pipeline$map_args) && !length(pipeline$map_args)) pipeline$map_args <- character()
  if (!is.character(pipeline$map_args) || anyNA(pipeline$map_args) ||
      any(grepl("[\r\n{}]", pipeline$map_args)))
    stop("MAP application arguments must be static argv.", call. = FALSE)
  .dshpc_validate_argv_runner(list(command = pipeline$executable,
    args_template = pipeline$map_args))
  if (identical(pipeline$kind, "monai")) {
    if (!identical(pipeline$entrypoint, "app.json") || !"pkg.json" %in% files)
      stop("MAP runners require pinned app.json and pkg.json manifests.", call. = FALSE)
  } else if (length(pipeline$map_args)) {
    stop("map_args is only valid for MONAI Application Packages.", call. = FALSE)
  }
  if (!length(config$outputs) ||
      is.null(config$resources$cpu_slots) || is.null(config$resources$memory_mb))
    stop("Pipeline runners require declared outputs, CPU and memory.", call. = FALSE)
  config$pipeline <- pipeline
  config
}

.dshpc_pipeline_assert_backend <- function(config, settings) {
  pipeline <- config$pipeline
  if (is.null(pipeline)) return(invisible(TRUE))
  if (identical(pipeline$network, "none") &&
      !identical(settings$container_network %||% "none", "none"))
    stop("Pipeline runner requires container_network='none'.", call. = FALSE)
  if (identical(.executor_backend_name(settings), "kubernetes")) {
    if (identical(pipeline$network, "none") && !isTRUE(settings$kubernetes_network_policy_enforced))
      stop("Pipeline runner requires enforced Kubernetes network isolation.", call. = FALSE)
  } else {
    container <- .backend_runner_container(config, settings)
    if (is.null(container) || !container$runtime$name %in% c("docker", "podman", "apptainer", "singularity") ||
        !nzchar(container$runtime$command))
      stop("Pipeline runner requires an available isolating container backend.", call. = FALSE)
  }
  invisible(TRUE)
}

.dshpc_stage_pipeline_bundle <- function(config, request_dir) {
  pipeline <- config$pipeline
  if (is.null(pipeline)) return(invisible(NULL))
  entries <- pipeline$bundle$files
  sources <- vapply(entries, function(entry)
    .sdk_regular_file(file.path(pipeline$bundle$directory, entry$file)), character(1))
  .dshpc_assert_artifact_budget(unname(sources), "input")
  for (i in seq_along(entries)) {
    if (!identical(digest::digest(file = sources[[i]], algo = "sha256"), entries[[i]]$sha256))
      stop("Installed pipeline bundle checksum does not match.", call. = FALSE)
  }
  root <- file.path(request_dir, ".pipeline")
  pipeline$bundle$directory <- NULL
  pipeline$resources <- config$resources
  pipeline$timeout_secs <- config$timeout_secs
  pipeline$schema_version <- 1L
  manifest_json <- as.character(jsonlite::toJSON(pipeline,
    auto_unbox = TRUE, null = "null", digits = NA))
  if (.dshpc_path_is_symlink(root))
    stop("Pipeline staging directory must not be a symbolic link.", call. = FALSE)
  if (file.exists(root)) {
    if (!dir.exists(root)) stop("Pipeline staging directory is unavailable.", call. = FALSE)
    .dshpc_assert_artifact_budget(root, "input")
    expected <- c("manifest.json", paste0("bundle/", vapply(entries, `[[`, character(1), "file")))
    identical_stage <- tryCatch({
      manifest_file <- .sdk_regular_file(file.path(root, "manifest.json"))
      setequal(list.files(root, recursive = TRUE, all.files = TRUE, no.. = TRUE), expected) &&
        identical(paste(readLines(manifest_file, warn = FALSE), collapse = "\n"), manifest_json) &&
        all(vapply(entries, function(entry) identical(digest::digest(
          file = .sdk_regular_file(file.path(root, "bundle", entry$file)), algo = "sha256"),
          entry$sha256), logical(1)))
    }, error = function(e) FALSE)
    if (identical_stage) return(invisible(root))
    # A previous interrupted copy is private scratch. Rebuild only after
    # checking its tree and the complete original pinned source set above.
    unlink(root, recursive = TRUE, force = TRUE)
    if (file.exists(root)) stop("Unable to reset pipeline staging directory.", call. = FALSE)
  }
  .dshpc_assert_artifact_budget(c(request_dir, unname(sources)), "input")
  .dshpc_with_private_umask(dir.create(file.path(root, "bundle"), recursive = TRUE, mode = "0770"))
  for (i in seq_along(entries)) {
    target <- file.path(root, "bundle", entries[[i]]$file)
    .dshpc_with_private_umask(dir.create(dirname(target), recursive = TRUE,
      showWarnings = FALSE, mode = "0770"))
    if (!file.copy(sources[[i]], target, overwrite = FALSE) ||
        !identical(digest::digest(file = target, algo = "sha256"), entries[[i]]$sha256))
      stop("Staged pipeline bundle checksum does not match.", call. = FALSE)
    Sys.chmod(target, "0660")
  }
  .dshpc_with_private_umask(writeLines(manifest_json, file.path(root, "manifest.json")))
  invisible(root)
}
