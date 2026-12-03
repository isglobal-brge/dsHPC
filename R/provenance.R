# Optional server-side provenance. No provenance is sent through DS methods.

#' Configure an optional provenance signer
#' @param private_key_file Private Ed25519 PEM file on the control host.
#' @param builder_id Stable absolute URI identifying the trusted site builder.
#' @param python Absolute Python executable with cryptography installed.
#' @return A signer configuration for [ds_export_provenance()].
#' @export
ds_provenance_signer <- function(private_key_file, builder_id, python) {
  private_key_file <- .sdk_regular_file(private_key_file)
  if (bitwAnd(as.integer(file.info(private_key_file)$mode), strtoi("077", 8L)) != 0L)
    stop("Provenance signing key must be private (0600 or stricter).", call. = FALSE)
  if (!is.character(builder_id) || length(builder_id) != 1L || is.na(builder_id) ||
      !grepl("^(https://|urn:)[^[:space:]]+$", builder_id) || nchar(builder_id) > 1024L)
    stop("builder_id must be an absolute HTTPS or URN identifier.", call. = FALSE)
  if (!is.character(python) || length(python) != 1L || is.na(python) ||
      !startsWith(python, "/") || file.access(python, 1L) != 0L)
    stop("An absolute Python executable is required for provenance.", call. = FALSE)
  structure(list(private_key_file = private_key_file, builder_id = builder_id,
    python = python), class = "dshpc_provenance_signer")
}

#' Export signed provenance for a completed job or publication
#'
#' Trusted server-package API; never a DataSHIELD method. Artifacts stay on the
#' server. File names, paths, identities, logs and parameter values are excluded
#' by default. A domain must authorize access and review any parameter allowlist.
#' Digests and workflow metadata are themselves private, not disclosure-safe.
#' @param job_id Private job identifier retained by the domain package.
#' @param destination New directory below an existing private server directory.
#' @param required_label Exact job domain label.
#' @param signer Configuration returned by [ds_provenance_signer()].
#' @param public_parameters Named list of step indices to character vectors of
#'   explicitly approved parameter names, for example list(`1` = "threshold").
#' @param publication_step Optional completed publication step index. The export
#'   describes that publication's job lineage, not unregistered domain storage.
#' @return Invisibly, the private export directory.
#' @export
ds_export_provenance <- function(job_id, destination, required_label, signer,
                                 public_parameters = list(), publication_step = NULL) {
  .dshpc_require_trusted_server_caller()
  required_label <- .dshpc_require_label_value(required_label, "A domain label is required.")
  .dshpc_require_trusted_server_caller(required_label)
  job_id <- .validate_identifier(job_id, "job_id")
  if (!inherits(signer, "dshpc_provenance_signer"))
    stop("An explicit provenance signer is required.", call. = FALSE)
  signer <- do.call(ds_provenance_signer, unclass(signer))
  db <- .db_connect()
  on.exit(.db_close(db), add = TRUE)
  snapshot <- .dshpc_provenance_snapshot(db, job_id, required_label,
    public_parameters, publication_step)
  .dshpc_provenance_bridge(list(action = "export", snapshot = snapshot,
    destination = destination, private_key_file = signer$private_key_file,
    builder_id = signer$builder_id), signer$python)
  invisible(normalizePath(destination, mustWork = TRUE))
}

#' Verify a signed dsHPC provenance bundle
#'
#' Verification pins a public key supplied independently of the bundle, checks
#' both metadata files and optionally compares actual artifact bytes by digest.
#' This verifies the signature and dsHPC export structure, not scientific validity,
#' hardware attestation, a SLSA level, or general JSON-LD/RO-Crate conformance.
#' @param directory Export directory.
#' @param public_key_file Independently trusted Ed25519 public PEM file.
#' @param python Absolute Python executable with cryptography installed.
#' @param artifacts Optional named character vector mapping exported subject
#'   aliases (such as output_001) to existing local files for digest verification.
#' @param expected_builder Expected builder URI, trusted with the public key.
#' @return TRUE invisibly on success; an error on any failed check.
#' @export
ds_verify_provenance <- function(directory, public_key_file, python,
                                 expected_builder, artifacts = character()) {
  if (!is.character(artifacts) || anyNA(artifacts) ||
      (length(artifacts) && (is.null(names(artifacts)) ||
        anyNA(names(artifacts)) || any(!nzchar(names(artifacts))) || anyDuplicated(names(artifacts)))))
    stop("artifacts must map unique subject aliases to files.", call. = FALSE)
  if (!is.character(expected_builder) || length(expected_builder) != 1L ||
      is.na(expected_builder) || !nzchar(expected_builder))
    stop("The expected signer-builder pair must be pinned.", call. = FALSE)
  .dshpc_provenance_bridge(list(action = "verify", directory = directory,
    public_key_file = .sdk_regular_file(public_key_file),
    artifacts = as.list(artifacts), expected_builder = expected_builder), python)
  invisible(TRUE)
}

.dshpc_provenance_bridge <- function(request, python) {
  if (!is.character(python) || length(python) != 1L || is.na(python) ||
      !startsWith(python, "/") || file.access(python, 1L) != 0L)
    stop("An absolute Python executable is required for provenance.", call. = FALSE)
  script <- system.file("provenance", "dshpc_provenance.py", package = "dsHPC")
  if (!nzchar(script)) stop("Provenance helper is unavailable.", call. = FALSE)
  payload <- jsonlite::toJSON(request, auto_unbox = TRUE, null = "null", digits = NA)
  result <- .dshpc_system2(python, script, input = payload, stdout = TRUE,
    stderr = FALSE, env = "PYTHONDONTWRITEBYTECODE=1", timeout = 60)
  if (!is.null(attr(result, "status")) || !identical(result, "{\"ok\":true}"))
    stop("Provenance export or verification failed.", call. = FALSE)
  invisible(TRUE)
}

.dshpc_provenance_digest <- function(value) {
  if (!is.character(value) || length(value) != 1L || is.na(value) ||
      !grepl("^[a-f0-9]{64}$", value))
    stop("Verified provenance digest is unavailable.", call. = FALSE)
  value
}

.dshpc_provenance_snapshot <- function(db, job_id, required_label,
                                       public_parameters, publication_step) {
  job <- .store_get_job(db, job_id)
  if (is.null(job) || !identical(job$label, required_label))
    stop("Job does not belong to the requested domain.", call. = FALSE)
  if (!job$state %in% c("FINISHED", "PUBLISHED", "FAILED", "CANCELLED"))
    stop("Provenance requires a terminal job.", call. = FALSE)
  spec <- .store_get_spec(db, job_id)
  if (!isTRUE(.dshpc_assert_runtime_identity(spec)))
    stop("Provenance requires a sealed runtime identity; recompute legacy jobs.", call. = FALSE)
  steps <- DBI::dbGetQuery(db, "SELECT * FROM steps WHERE job_id = ? ORDER BY step_index",
    params = list(job_id))
  rows <- DBI::dbGetQuery(db, "SELECT * FROM outputs WHERE job_id = ? ORDER BY id",
    params = list(job_id))
  if (nrow(rows) && !.dshpc_verify_job_outputs(db, job_id))
    stop("Job output integrity check failed.", call. = FALSE)
  if (!is.list(public_parameters) || (length(public_parameters) &&
      (is.null(names(public_parameters)) || anyDuplicated(names(public_parameters)) ||
       any(!names(public_parameters) %in% as.character(seq_along(spec$steps))))))
    stop("public_parameters must select existing step indices.", call. = FALSE)
  publication <- NULL
  if (!is.null(publication_step)) {
    if (!is.numeric(publication_step) || length(publication_step) != 1L ||
        is.na(publication_step) || !publication_step %in% seq_along(spec$steps) ||
        !spec$steps[[publication_step]]$type %in% c("publish_asset", "publish_dataset") ||
        !identical(steps$state[match(publication_step, steps$step_index)], "done"))
      stop("publication_step must identify a completed publication.", call. = FALSE)
    publication_step <- as.integer(publication_step)
    # Match the v2 publication idempotency key without exporting provider refs.
    publication <- digest::digest(list(job_id = job_id, step_index = publication_step,
      publisher = spec$steps[[publication_step]]$publish_kind), algo = "sha256")
  }
  settings <- .dshpc_settings_for_spec(spec)
  inputs <- outputs <- runners <- parameters <- workflow <- list()
  for (i in seq_along(spec$steps)) {
    step <- spec$steps[[i]]
    selected <- public_parameters[[as.character(i)]] %||% character()
    config <- step$config %||% list()
    if (!is.character(selected) || anyNA(selected) || anyDuplicated(selected) ||
        any(!selected %in% names(config)))
      stop("Public parameter selection is invalid.", call. = FALSE)
    approved <- config[selected]
    if (length(approved)) {
      if (any(grepl("password|secret|token|credential|patient|subject|(^|_)key($|_)",
                    names(approved), ignore.case = TRUE)))
        stop("Sensitive parameter names cannot be exported.", call. = FALSE)
      for (value in approved) {
        if (!(is.character(value) || is.logical(value) || is.numeric(value)) ||
            length(value) != 1L || is.object(value) || is.na(value) ||
            (is.numeric(value) && !is.finite(value)) || nchar(as.character(value)) > 4096L)
          stop("Public parameters must be bounded primitive scalars.", call. = FALSE)
      }
      parameters[[paste0("step_", i)]] <- approved
    }
    for (artifact in step$artifacts %||% list()) {
      inputs[[length(inputs) + 1L]] <- list(sha256 = .dshpc_provenance_digest(artifact$sha256))
    }
    request_path <- file.path(.dshpc_home(), "artifacts", job_id,
      sprintf("step_%03d", i), "input", "request.json")
    if (file.exists(request_path)) {
      .dshpc_validate_job_artifact_path(request_path, job_id, check_tree = TRUE)
      .sdk_regular_file(request_path)
      if (file.info(request_path)$size > 1024^2)
        stop("Runner request exceeds the provenance metadata bound.", call. = FALSE)
      request <- jsonlite::fromJSON(request_path, simplifyVector = FALSE)
      for (artifact in request$inputs %||% list()) {
        # Backends rewrite absolute roots; retained clones can also refer to
        # the source job. Preserve the confined suffix under the step input.
        path <- artifact$path
        if (!is.character(path) || length(path) != 1L || is.na(path))
          stop("Staged provenance input path is invalid.", call. = FALSE)
        roots <- c(dirname(request_path), .backend_map_path(dirname(request_path),
          "local_to_backend", settings))
        roots <- roots[startsWith(path, paste0(roots, "/"))]
        if (length(roots)) {
          relative <- substring(path, nchar(roots[[1L]]) + 2L)
        } else {
          marker <- regexpr("/step_[0-9]+/input/", path)
          if (marker[[1L]] < 0L)
            stop("Staged provenance input is unavailable.", call. = FALSE)
          relative <- substring(path, marker[[1L]] + attr(marker, "match.length")[[1L]])
        }
        .sdk_relative_file(relative)
        staged <- file.path(dirname(request_path), relative)
        staged <- .sdk_regular_file(staged)
        .dshpc_validate_job_artifact_path(staged, job_id, check_tree = TRUE)
        if (!identical(digest::digest(staged, "sha256", file = TRUE), artifact$sha256))
          stop("Staged provenance input integrity check failed.", call. = FALSE)
        inputs[[length(inputs) + 1L]] <- list(sha256 = .dshpc_provenance_digest(artifact$sha256))
      }
    }
    workflow[[i]] <- list(type = step$type, plane = step$plane,
      state = steps$state[match(i, steps$step_index)])
    if (!is.null(step$runner)) {
      cfg <- .load_runner_config(step$runner)
      if (is.null(cfg)) stop("Runner provenance is unavailable.", call. = FALSE)
      definition <- jsonlite::toJSON(.canonicalise_spec(cfg), auto_unbox = TRUE,
        null = "null", digits = NA)
      rd <- list(name = paste0("runner_", i),
        sha256 = digest::digest(definition, "sha256", serialize = FALSE),
        kind = cfg$pipeline$kind %||% "argv", version = cfg$pipeline$version)
      # Record pinned image identities, never registry URLs or credential paths.
      image <- cfg$container$image %||% cfg$image %||% cfg$container_image %||% NULL
      if (is.null(image) && identical(.executor_backend_name(settings), "kubernetes"))
        image <- settings$kubernetes_image
      if (!is.null(image) && nzchar(image)) {
        if (!is.character(image) || length(image) != 1L ||
            !grepl("@sha256:[a-f0-9]{64}$", image))
          stop("Provenance requires a pinned container image digest.", call. = FALSE)
        rd$image_sha256 <- sub("^.*@sha256:", "", image)
      }
      if (!is.null(cfg$pipeline$bundle$sha256))
        rd$bundle_sha256 <- .dshpc_provenance_digest(cfg$pipeline$bundle$sha256)
      runners[[length(runners) + 1L]] <- rd
    }
  }
  # Export byte digests, not dsHPC's directory-manifest digest as a file digest.
  for (i in seq_len(nrow(rows))) {
    if (!identical(digest::digest(rows$manifest_json[[i]], "sha256", serialize = FALSE),
                   rows$content_sha256[[i]]))
      stop("Stored output manifest integrity check failed.", call. = FALSE)
    manifest <- jsonlite::fromJSON(rows$manifest_json[[i]], simplifyVector = FALSE)
    for (entry in manifest$entries) {
      if (identical(entry$type, "file")) {
        outputs[[length(outputs) + 1L]] <- list(sha256 = .dshpc_provenance_digest(entry$sha256))
      }
    }
  }
  # Unnamed arrays must remain arrays even for a single element in JSON.
  list(schema_version = 1L, invocation_id = paste0("urn:sha256:",
      digest::digest(job_id, "sha256", serialize = FALSE)),
    state = job$state, started = job$started_at %||% job$submitted_at,
    finished = job$finished_at, publication = publication,
    workflow_sha256 = digest::digest(job$spec_json, "sha256", serialize = FALSE),
    runtime_sha256 = .dshpc_provenance_digest(spec$.dshpc_runtime_identity),
    runtime_revision = spec$.dshpc_runtime_revision,
    inputs = unname(inputs), outputs = unname(outputs), runners = unname(runners),
    parameters = parameters, workflow = unname(workflow),
    package_version = as.character(utils::packageVersion("dsHPC")))
}
