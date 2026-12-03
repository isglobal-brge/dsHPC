# Optional, administrator-controlled external execution security.

#' Declare a minimised input for delegation
#'
#' Builds a file descriptor compatible with `ds_step_run_artifact(artifacts=)`.
#' Staging assigns a fresh opaque filename for each job. The domain package must
#' actually perform the declared minimisation before passing this file; this
#' helper does not crop, anonymise or authorise it. Crop coordinates describe the
#' already prepared ROI and stay in the private job request.
#'
#' @param path Existing server-side regular file.
#' @param kind Declared domain input kind.
#' @param crop Optional named list with numeric `origin` and `size` vectors.
#' @param minimised Whether the domain has applied its declared minimisation.
#' @return A file descriptor with a SHA-256 content digest and minimisation metadata.
#' @export
ds_delegation_input <- function(path, kind = "file", crop = NULL,
                                minimised = FALSE) {
  if (!is.logical(minimised) || length(minimised) != 1L || is.na(minimised))
    stop("minimised must be TRUE or FALSE.", call. = FALSE)
  if (!is.null(crop)) {
    valid <- is.list(crop) && identical(sort(names(crop)), c("origin", "size")) &&
      is.numeric(crop$origin) && is.numeric(crop$size) &&
      length(crop$origin) %in% 2:3 && length(crop$origin) == length(crop$size) &&
      all(is.finite(c(crop$origin, crop$size))) && all(crop$size > 0)
    if (!isTRUE(valid)) stop("crop must declare finite origin and positive size vectors.", call. = FALSE)
  }
  descriptor <- ds_input_file(path, kind = kind)
  descriptor$minimisation <- list(applied = minimised, crop = crop)
  descriptor
}

#' @keywords internal
.dshpc_delegation_policy <- function(settings = .dshpc_settings(), required = TRUE) {
  path <- settings$delegation_policy_file %||% .dshpc_option("delegation_policy_file", "")
  if (!is.character(path) || length(path) != 1L || is.na(path) || !nzchar(path)) {
    if (!required) return(NULL)
    stop("External execution requires an administrator delegation policy and pinned supervisor signer.", call. = FALSE)
  }
  if (!file.exists(path) || dir.exists(path) || .dshpc_path_is_symlink(path) ||
      file.info(path)$size > 1024^2 ||
      bitwAnd(as.integer(file.info(path)$mode), strtoi("022", 8L)) != 0L)
    stop("Delegation policy file is unavailable or writable by other identities.", call. = FALSE)
  policy <- tryCatch(jsonlite::fromJSON(path, simplifyVector = FALSE), error = function(e) NULL)
  if (!is.list(policy) || !is.character(policy$mode) || length(policy$mode) != 1L ||
      !policy$mode %in% c("trusted", "confidential"))
    stop("Delegation policy must select trusted or confidential mode.", call. = FALSE)
  if (identical(.dshpc_option("mode", "development"), "production") &&
      (identical(policy$verifier, "simulated") || identical(policy$production, FALSE)))
    stop("A test delegation policy is refused in production mode.", call. = FALSE)
  if (identical(policy$verifier, "simulated") && !identical(policy$production, FALSE))
    stop("SIMULATED / NO HARDWARE CONFIDENTIALITY is refused in production.", call. = FALSE)
  policy
}

#' @keywords internal
.dshpc_delegation_policy_identity <- function(settings = .dshpc_settings()) {
  policy <- .dshpc_delegation_policy(settings, required = FALSE)
  if (is.null(policy)) return(NULL)
  digest::digest(jsonlite::toJSON(.canonicalise_spec(policy), auto_unbox = TRUE,
    null = "null", digits = NA), algo = "sha256", serialize = FALSE)
}

#' @keywords internal
.dshpc_delegation_python <- function(settings = .dshpc_settings()) {
  value <- settings$delegation_python %||% .dshpc_option("delegation_python", "")
  if (!is.character(value) || length(value) != 1L || is.na(value) ||
      !grepl("^/", value) || !file.exists(value) || file.access(value, 1L) != 0L)
    stop("External execution requires delegation_python with the cryptography package.", call. = FALSE)
  value
}

#' @keywords internal
.dshpc_delegation_bridge <- function(request, settings = .dshpc_settings()) {
  script <- system.file("delegation", "dshpc_delegation.py", package = "dsHPC")
  if (!nzchar(script)) stop("Delegation protocol implementation is unavailable.", call. = FALSE)
  payload <- jsonlite::toJSON(request, auto_unbox = TRUE, null = "null", digits = NA)
  if (nchar(payload, type = "bytes") > 1024^2)
    stop("Delegation request exceeds its size limit.", call. = FALSE)
  request_path <- tempfile("dshpc-private-delegation-")
  on.exit(unlink(request_path), add = TRUE)
  old_umask <- Sys.umask("0077")
  tryCatch(writeLines(payload, request_path, useBytes = TRUE), finally = Sys.umask(old_umask))
  result <- processx::run(.dshpc_delegation_python(settings),
    c(script, "bridge"), stdin = request_path, timeout = 60,
    error_on_status = FALSE, echo = FALSE,
    env = c(PATH = "/usr/bin:/bin", PYTHONDONTWRITEBYTECODE = "1", LANG = "C.UTF-8"))
  if (!identical(result$status, 0L) || nchar(result$stdout, type = "bytes") > 1024^2)
    stop("Delegated execution security verification failed.", call. = FALSE)
  tryCatch(jsonlite::fromJSON(result$stdout, simplifyVector = FALSE),
    error = function(e) stop("Delegation protocol returned an invalid response.", call. = FALSE))
}

#' @keywords internal
.dshpc_prepare_delegated_step <- function(db, job_id, step_index, step_dir,
                                         input_dir, prepared,
                                         settings = .dshpc_settings()) {
  policy <- .dshpc_delegation_policy(settings)
  spec <- .store_get_spec(db, job_id)
  step_row <- DBI::dbGetQuery(db, "SELECT attempt_id FROM steps WHERE job_id = ? AND step_index = ?",
    params = list(job_id, as.integer(step_index)))
  current <- if (nrow(step_row) && "attempt_id" %in% names(step_row)) step_row$attempt_id[[1]] else NULL
  if (!is.character(current) || length(current) != 1L || is.na(current) || !nzchar(current)) current <- uuid::UUIDgenerate()
  previous <- DBI::dbGetQuery(db, "SELECT context_json FROM delegation_contexts WHERE job_id = ? AND step_index = ?",
                             params = list(job_id, as.integer(step_index)))
  attempt <- if (nrow(previous)) jsonlite::fromJSON(previous$context_json[[1]])$attempt + 1L else 1L
  sources <- list()
  if (!is.null(prepared$input_dir) && dir.exists(prepared$input_dir)) {
    .dshpc_validate_job_artifact_path(prepared$input_dir, job_id, check_tree = TRUE)
    paths <- list.files(prepared$input_dir, full.names = TRUE, recursive = TRUE,
                        all.files = TRUE, no.. = TRUE)
    paths <- paths[!dir.exists(paths)]
    if (length(paths)) sources <- stats::setNames(as.list(paths),
      substring(paths, nchar(prepared$input_dir) + 2L))
  }
  parameters <- prepared$step$config %||% list()
  # Python canonicalises and hashes this private request; no values enter argv/env.
  private <- list(parameters = parameters, command = prepared$command,
                  argv = as.list(prepared$args), inputs = prepared$step$artifacts %||% list(),
                  output_contract = prepared$runner_config$outputs %||% list())
  if (!is.null(prepared$request_file) && file.exists(prepared$request_file))
    private$runner_request <- jsonlite::fromJSON(prepared$request_file, simplifyVector = FALSE)
  request_file <- file.path(step_dir, "delegation-request.json")
  bundle_dir <- file.path(step_dir, paste0("sealed-", current))
  runtime <- spec$.dshpc_runtime_identity %||% spec$.dshpc_runtime_revision %||%
    digest::digest(.canonicalise_spec(prepared$runner_config), algo = "sha256")
  metadata <- list(job_id = job_id, step_index = as.integer(step_index),
    attempt_id = current, attempt = as.integer(attempt), runtime_digest = runtime,
    contract_digest = digest::digest(jsonlite::toJSON(.canonicalise_spec(
      prepared$runner_config), auto_unbox = TRUE, null = "null"), algo = "sha256", serialize = FALSE))
  if (identical(policy$mode, "confidential")) {
    bootstrap <- policy$bootstrap_command
    if (!is.character(bootstrap) || length(bootstrap) != 1L ||
        !grepl("^/", bootstrap) || file.access(bootstrap, 1L) != 0L)
      stop("Confidential delegation requires an approved bootstrap adapter.", call. = FALSE)
    if (!identical(prepared$runner_config$protocol, "request_v1"))
      stop("Confidential delegation requires a request_v1 runner.", call. = FALSE)
  }
  response <- .dshpc_delegation_bridge(list(operation = "prepare", policy = policy,
    metadata = metadata, private_request = private, sources = sources,
    bundle_dir = bundle_dir, request_file = request_file), settings)
  DBI::dbExecute(db, "INSERT OR REPLACE INTO delegation_contexts (job_id, step_index, attempt_id, context_json, policy_json) VALUES (?, ?, ?, ?, ?)",
    params = list(job_id, as.integer(step_index), current,
      as.character(jsonlite::toJSON(response$context, auto_unbox = TRUE, null = "null")),
      as.character(jsonlite::toJSON(policy, auto_unbox = TRUE, null = "null"))))
  prepared$delegation_request <- request_file
  if (identical(policy$mode, "confidential")) {
    # The scheduler gets only a ciphertext bundle and fixed bootstrap argv.
    # The original private request remains exclusively on the data node.
    prepared$command <- bootstrap
    prepared$raw_command <- bootstrap
    prepared$args <- c("--request", file.path(bundle_dir, "request.json"),
                       "--bundle", bundle_dir, "--output", prepared$output_dir)
    prepared$input_dir <- bundle_dir
    prepared$request_dir <- bundle_dir
    prepared$request_file <- file.path(bundle_dir, "request.json")
    prepared$runner_dir <- NULL
    prepared$runner_config$container <- NULL
    prepared$runner_config$image <- NULL
    prepared$runner_config$container_image <- NULL
    prepared$env_vars <- prepared$env_vars[!grepl("INPUT|REQUEST|RUNNER", names(prepared$env_vars))]
  }
  prepared
}

#' @keywords internal
.dshpc_verify_delegated_result <- function(db, job_id, step_index, step_dir,
                                          attempt_id = NULL,
                                          settings = .dshpc_settings()) {
  row <- DBI::dbGetQuery(db, "SELECT * FROM delegation_contexts WHERE job_id = ? AND step_index = ?",
                        params = list(job_id, as.integer(step_index)))
  if (nrow(row) != 1L) stop("Delegated result has no authorized attempt.", call. = FALSE)
  context <- jsonlite::fromJSON(row$context_json[[1]], simplifyVector = FALSE)
  policy <- jsonlite::fromJSON(row$policy_json[[1]], simplifyVector = FALSE)
  live_policy <- .dshpc_delegation_policy(settings)
  if (!identical(.canonicalise_spec(policy), .canonicalise_spec(live_policy)))
    stop("Delegation policy changed after submission.", call. = FALSE)
  if (!is.null(attempt_id) && !identical(context$attempt_id, attempt_id))
    stop("Delegated result belongs to a stale attempt.", call. = FALSE)
  accepted <- DBI::dbGetQuery(db, "SELECT 1 FROM delegation_acceptances WHERE job_id = ? AND step_index = ? AND attempt_id = ?",
    params = list(job_id, as.integer(step_index), context$attempt_id))
  if (nrow(accepted)) stop("Delegated completion was already accepted.", call. = FALSE)
  destination <- file.path(.dshpc_home(), "artifacts", job_id,
    paste0(sprintf("verified_step_%03d_", step_index), context$attempt_id), "output")
  if (!is.character(context$attempt_id) || length(context$attempt_id) != 1L ||
      !grepl("^[A-Za-z0-9_-]{1,128}$", context$attempt_id))
    stop("Delegated attempt identifier is invalid.", call. = FALSE)
  parent <- dirname(destination)
  if (.dshpc_path_is_symlink(parent)) stop("Delegation quarantine is unavailable.", call. = FALSE)
  .dshpc_with_private_umask(dir.create(parent, mode = "0700", showWarnings = FALSE))
  .dshpc_validate_job_artifact_path(parent, job_id, check_tree = TRUE)
  # An interrupted pre-transaction verification has no acceptance row; recopy it.
  if (dir.exists(destination)) {
    .dshpc_validate_job_artifact_path(destination, job_id, check_tree = TRUE)
    unlink(destination, recursive = TRUE, force = TRUE)
  }
  result <- .dshpc_delegation_bridge(list(operation = "verify", policy = policy,
    context = context, receipt_file = file.path(step_dir, "delegation-result.json"),
    output_dir = file.path(step_dir, "output"), destination = destination), settings)
  .dshpc_validate_job_artifact_path(result$output_dir, job_id, check_tree = TRUE)
  result
}

#' @keywords internal
.dshpc_accept_delegated_result <- function(db, job_id, step_index, receipt) {
  # Caller owns BEGIN/COMMIT and registers verified outputs in this transaction.
  valid <- is.list(receipt) && is.character(receipt$receipt_hash) &&
    length(receipt$receipt_hash) == 1L && grepl("^[0-9a-f]{64}$", receipt$receipt_hash) &&
    is.character(receipt$attempt_id) && length(receipt$attempt_id) == 1L
  if (!isTRUE(valid)) stop("Invalid delegated acceptance receipt.", call. = FALSE)
  current <- DBI::dbGetQuery(db, "SELECT attempt_id FROM delegation_contexts WHERE job_id = ? AND step_index = ?",
    params = list(job_id, as.integer(step_index)))
  if (nrow(current) != 1L || !identical(current$attempt_id[[1]], receipt$attempt_id))
    stop("Delegated completion belongs to a stale attempt.", call. = FALSE)
  DBI::dbExecute(db, "INSERT INTO delegation_acceptances (receipt_hash, job_id, step_index, attempt_id, accepted_at) VALUES (?, ?, ?, ?, ?)",
    params = list(receipt$receipt_hash, job_id, as.integer(step_index), receipt$attempt_id,
      format(Sys.time(), "%Y-%m-%dT%H:%M:%OS3Z", tz = "UTC")))
  invisible(TRUE)
}

#' @keywords internal
.dshpc_delegation_committed <- function(receipt, settings = .dshpc_settings()) {
  policy <- .dshpc_delegation_policy(settings)
  if (!identical(policy$mode, "confidential")) return(invisible(TRUE))
  .dshpc_delegation_bridge(list(operation = "acknowledge", policy = policy,
    attempt_id = receipt$attempt_id, receipt_hash = receipt$receipt_hash), settings)
  invisible(TRUE)
}

#' @keywords internal
.dshpc_assert_delegation_policy <- function(spec,
    settings = .dshpc_settings_for_spec(spec)) {
  artifact <- any(vapply(spec$steps %||% list(), function(step)
    identical(step$plane, "artifact"), logical(1)))
  if (!artifact) return(invisible(TRUE))
  policy <- .dshpc_delegation_policy(settings, required = FALSE)
  if (!is.null(policy) && identical(policy$mode, "confidential") &&
      identical(.executor_backend_name(settings), "embedded"))
    stop("Confidential execution requires a delegated attested bootstrap; embedded execution is refused.", call. = FALSE)
  invisible(TRUE)
}
