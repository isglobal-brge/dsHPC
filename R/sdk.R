# Stable server-package SDK. These functions are not DataSHIELD methods.

#' Declare a typed runner parameter
#' @param type One of string, number, integer, or boolean.
#' @param required Whether the parameter must be supplied.
#' @param min,max Inclusive numeric bounds.
#' @param enum Optional vector of permitted values.
#' @param max_length Maximum string length in bytes.
#' @return A parameter contract for [ds_runner()].
#' @export
ds_param <- function(type = c("string", "number", "integer", "boolean"),
                     required = TRUE, min = NULL, max = NULL, enum = NULL,
                     max_length = 4096L) {
  type <- match.arg(type)
  out <- list(type = type, required = required, min = min, max = max,
    enum = enum, max_length = max_length)
  .dshpc_validate_param_schema(out)
  out
}

#' Declare a runner input contract
#' @param kind Domain-defined input kind, such as image or table.
#' @param file Optional relative filename used to resolve staged upstream input.
#' @param required Whether the input must be present.
#' @return An input contract for [ds_runner()].
#' @export
ds_input <- function(kind = "file", file = NULL, required = TRUE) {
  .validate_identifier(kind, "Input kind")
  .sdk_logical(required, "required")
  if (!is.null(file)) .sdk_relative_file(file)
  list(kind = kind, file = file, required = required)
}

#' Declare a runner output contract
#' @param file Relative output filename.
#' @param kind Domain-defined output kind.
#' @param schema Domain schema identifier, validated by the domain publisher.
#' @param required Whether the output must exist.
#' @return An output contract for [ds_runner()].
#' @export
ds_output <- function(file, kind = "file", schema = NULL, required = TRUE) {
  .sdk_relative_file(file)
  .validate_identifier(kind, "Output kind")
  .sdk_logical(required, "required")
  if (!is.null(schema)) .validate_identifier(schema, "Output schema")
  list(file = file, kind = kind, schema = schema, required = required)
}

#' Declare an argv-only artifact runner
#'
#' The default request protocol passes a private JSON file containing params
#' and staged inputs. The command receives only static arguments and the
#' placeholders `{request_file}`, `{input_dir}`, `{output_dir}`, `{step_dir}`.
#' Shell commands and interpreter text execution are rejected. Registration is
#' restricted to trusted server packages; runtime approval remains site policy.
#' @param name Registry name using letters, numbers, and underscores.
#' @param command Approved executable name or absolute path.
#' @param args Character vector of separate arguments; never a shell command.
#' @param params Named parameter contracts from [ds_param()].
#' @param inputs Named contracts from [ds_input()].
#' @param outputs Named contracts from [ds_output()].
#' @param resources Named resource demands, using memory_mb, cpu_slots, and gpus.
#' @param timeout_secs Positive finite execution timeout.
#' @param protocol `request_v1` (recommended) or legacy `argv_v1`.
#' @param env Explicit non-secret runtime knobs; only the runtime allowlist works.
#' @return A runner declaration accepted by [register_dshpc_runner()].
#' @export
ds_runner <- function(name, command, args = c("--request", "{request_file}",
                      "--output", "{output_dir}"), params = list(),
                      inputs = list(), outputs = list(),
                      resources = list(memory_mb = 256L, cpu_slots = 1L),
                      timeout_secs = 60, protocol = c("request_v1", "argv_v1"),
                      env = list()) {
  protocol <- match.arg(protocol)
  .validate_runner_config(list(schema_version = 2L, name = name,
    command = command, args_template = args, protocol = protocol,
    params = params, allowed_params = names(params) %||% character(),
    inputs = inputs, outputs = outputs, resources = resources,
    timeout_secs = timeout_secs, env = env))
}

#' Describe an authorized immutable local input file
#'
#' Domain code must authorize and minimise the file before constructing this
#' descriptor. The runtime verifies its digest and stages a pseudonymous copy.
#' Paths and content digests stay on the server.
#' @param path Existing regular file with no symbolic-link path component.
#' @param kind Domain input kind matching its runner contract.
#' @param sha256 Optional expected lowercase SHA-256 digest.
#' @return A file descriptor for the artifacts argument of [ds_step_run_artifact()].
#' @export
ds_input_file <- function(path, kind = "file", sha256 = NULL) {
  path <- .sdk_regular_file(path)
  .validate_identifier(kind, "Input kind")
  actual <- digest::digest(file = path, algo = "sha256")
  if (!is.null(sha256) && !identical(sha256, actual))
    stop("Input content checksum does not match.", call. = FALSE)
  list(path = path, sha256 = actual, kind = kind)
}

#' Reference a named upstream pipeline output
#' @param node Upstream pipeline node identifier.
#' @param output Named declared output or emitted output.
#' @return An input descriptor for [ds_pipeline_node()].
#' @export
ds_output_ref <- function(node, output) {
  .validate_identifier(node, "Node reference")
  .validate_identifier(output, "Output reference")
  list(ref = node, output = output)
}

#' Construct a validated domain publication
#'
#' A v2 publisher must validate schema, admissible membership and provenance
#' before returning this object. It cannot approve arbitrary client disclosure.
#' @param reference Opaque domain reference; never a file path or credential.
#' @param kind Domain reference kind.
#' @return A server-reusable publication object.
#' @export
ds_publication <- function(reference, kind = "domain_reference") {
  if (!is.character(reference) || length(reference) != 1L || is.na(reference) ||
      !nzchar(reference) || nchar(reference, type = "bytes") > 512L ||
      !grepl("^[A-Za-z0-9][A-Za-z0-9_.:-]*$", reference))
    stop("Publication requires an opaque bounded domain reference.", call. = FALSE)
  .validate_identifier(kind, "Publication kind")
  structure(list(reference = reference, kind = kind,
    classification = "server_reusable"), class = c("dshpc_publication", "list"))
}

#' Submit a server-built workflow
#'
#' This wrapper accepts a list directly. It authorizes the actual package caller
#' before entering the compatibility API and infers a missing domain label.
#' Use visibility = "global" on the job to obtain a logical tracking root;
#' private jobs keep their capability-scoped behavior. Domain packages remain
#' responsible for authorization and disclosure control.
#' @param job A job from [ds_job()].
#' @param session_env Owning DataSHIELD session environment.
#' @param unit_selection Optional sealed unit selection for durable orchestration.
#' @param tracking_id Optional explicit logical root.
#' @param tracking_role Child or primary role for an explicit root.
#' @param tracking_finalize Whether this primary completes publication.
#' @return Server-only submission handle. Do not return its bearer to analysts.
#' @export
ds_submit <- function(job, session_env = NULL, unit_selection = NULL,
                      tracking_id = NULL, tracking_role = c("child", "primary"),
                      tracking_finalize = FALSE) {
  .dshpc_require_trusted_server_caller()
  provider <- .dshpc_trusted_server_caller()
  if (!is.list(job)) stop("job must be a server-built specification.", call. = FALSE)
  if (is.null(job$label)) job$label <- provider
  if (!identical(provider, "dsHPC") &&
      !.dshpc_label_matches_package(job$label, provider))
    stop("Job label does not match its submitting package.", call. = FALSE)
  hpcSubmitInternal(job, session_env = session_env, unit_selection = unit_selection,
    tracking_id = tracking_id, tracking_role = match.arg(tracking_role),
    tracking_finalize = tracking_finalize)
}

#' Exercise a runner contract without a scheduler
#'
#' Runs an explicitly supplied R fake in-process. It creates private temporary
#' input/output directories, validates params and hashes outputs, and removes
#' all files on return. It never submits jobs, starts workers, or registers
#' client-safe output. Use only synthetic fixtures. Real subprocess execution is
#' tested through normal submission, not through this helper.
#' @param runner Declaration from [ds_runner()].
#' @param params Named scalar parameter values.
#' @param artifacts Named descriptors from [ds_input_file()].
#' @param execute Function(request, output_dir) implementing a synthetic fake.
#' @return Output metadata with content hashes, excluding temporary paths.
#' @export
ds_test_runner <- function(runner, params = list(), artifacts = list(), execute) {
  cfg <- .validate_runner_config(runner)
  if (!is.function(execute)) stop("execute must be a function.", call. = FALSE)
  step <- list(runner = cfg$name, config = params, artifacts = artifacts)
  .validate_runner_params(step, cfg, 1L)
  root <- tempfile("dshpc-sdk-")
  dir.create(root, mode = "0700")
  on.exit(unlink(root, recursive = TRUE, force = TRUE), add = TRUE)
  input <- file.path(root, "input")
  output <- file.path(root, "output")
  dir.create(input, mode = "0700")
  dir.create(output, mode = "0700")
  request <- .dshpc_prepare_runner_request(step, cfg, input)
  setTimeLimit(elapsed = cfg$timeout_secs, transient = TRUE)
  on.exit(setTimeLimit(cpu = Inf, elapsed = Inf, transient = FALSE), add = TRUE)
  withCallingHandlers(execute(request, output),
    warning = function(w) invokeRestart("muffleWarning"),
    message = function(m) invokeRestart("muffleMessage"))
  outputs <- .dshpc_validate_output_contract(output, cfg)
  lapply(outputs, function(x) x[setdiff(names(x), "path")])
}

.sdk_logical <- function(value, name) {
  if (!is.logical(value) || length(value) != 1L || is.na(value))
    stop(name, " must be one logical value.", call. = FALSE)
  invisible(TRUE)
}

.sdk_named_list <- function(x, name) {
  if (!is.list(x) || (length(x) && (is.null(names(x)) || anyNA(names(x)) ||
      any(!nzchar(names(x))) || anyDuplicated(names(x)))))
    stop(name, " must be a uniquely named list.", call. = FALSE)
  if (length(x)) for (nm in names(x)) .validate_identifier(nm, name)
  invisible(TRUE)
}

.sdk_relative_file <- function(file) {
  if (!is.character(file) || length(file) != 1L || is.na(file) || !nzchar(file) ||
      grepl("(^[/\\\\])|(^|[/\\\\])\\.\\.?([/\\\\]|$)|[\r\n:]", file) ||
      nchar(file, type = "bytes") > 1024L)
    stop("Contract filenames must be confined relative paths.", call. = FALSE)
  invisible(TRUE)
}

.sdk_regular_file <- function(path) {
  if (!is.character(path) || length(path) != 1L || is.na(path) || !nzchar(path) ||
      !file.exists(path) || !utils::file_test("-f", path) || dir.exists(path) ||
      grepl("(^|[/\\\\])\\.\\.([/\\\\]|$)|[\r\n]", path))
    stop("A regular input/output file is required.", call. = FALSE)
  parent <- path
  repeat {
    if (.dshpc_path_is_symlink(parent))
      stop("Input/output symbolic links are not allowed.", call. = FALSE)
    next_parent <- dirname(parent)
    if (identical(next_parent, parent) || identical(parent, ".")) break
    parent <- next_parent
  }
  identity <- .Call(C_dshpc_file_identity, path)
  if (!isTRUE(identity$regular) || !identical(as.numeric(identity$nlink), 1))
    stop("Input/output files must be regular files with one link.", call. = FALSE)
  normalizePath(path, winslash = "/", mustWork = TRUE)
}

.dshpc_validate_param_schema <- function(schema) {
  .sdk_named_list(schema, "Parameter schema")
  if (length(setdiff(names(schema), c("type", "required", "min", "max", "enum",
                                     "max_length"))))
    stop("Unknown parameter schema field.", call. = FALSE)
  if (!is.character(schema$type) || length(schema$type) != 1L ||
      is.na(schema$type) || !schema$type %in% c("string", "number", "integer", "boolean"))
    stop("Unsupported parameter type.", call. = FALSE)
  .sdk_logical(schema$required %||% TRUE, "required")
  for (bound in c("min", "max", "max_length")) {
    value <- schema[[bound]]
    if (!is.null(value) && (!is.numeric(value) || length(value) != 1L ||
        is.na(value) || !is.finite(value)))
      stop("Parameter bounds must be finite numbers.", call. = FALSE)
  }
  if ((!is.null(schema$min) || !is.null(schema$max)) &&
      !schema$type %in% c("number", "integer"))
    stop("Numeric bounds require a number or integer parameter.", call. = FALSE)
  if (!is.null(schema$min) && !is.null(schema$max) && schema$min > schema$max)
    stop("Parameter min exceeds max.", call. = FALSE)
  if (!is.null(schema$max_length) && (schema$max_length < 1 ||
      schema$max_length > 1048576 || schema$max_length != floor(schema$max_length)))
    stop("Invalid parameter max_length.", call. = FALSE)
  if (!is.null(schema$enum)) {
    if (!is.atomic(schema$enum) || !length(schema$enum) || anyNA(schema$enum))
      stop("Parameter enum must contain scalar values.", call. = FALSE)
    for (value in as.list(schema$enum))
      .dshpc_validate_param_value(value, schema[setdiff(names(schema), "enum")], "enum")
  }
  invisible(TRUE)
}

.dshpc_validate_param_value <- function(value, schema = NULL, name = "parameter") {
  valid_scalar <- is.atomic(value) && !is.object(value) && length(value) == 1L &&
    is.null(attributes(value)) && !is.na(value) &&
    (is.character(value) || is.logical(value) || is.numeric(value))
  if (!isTRUE(valid_scalar)) stop("Invalid scalar value for parameter '", name, "'.", call. = FALSE)
  if (is.numeric(value) && !is.finite(value))
    stop("Non-finite parameter '", name, "'.", call. = FALSE)
  type <- schema$type %||% NULL
  valid_type <- is.null(type) || switch(type,
    string = is.character(value), number = is.numeric(value),
    integer = is.numeric(value) && value == floor(value),
    boolean = is.logical(value), FALSE)
  if (!isTRUE(valid_type)) stop("Invalid type for parameter '", name, "'.", call. = FALSE)
  if (is.character(value) && (grepl("[\r\n]", value) ||
      nchar(value, type = "bytes") > (schema$max_length %||% 4096L)))
    stop("Invalid string for parameter '", name, "'.", call. = FALSE)
  if ((!is.null(schema$min) && value < schema$min) ||
      (!is.null(schema$max) && value > schema$max) ||
      (!is.null(schema$enum) && !value %in% schema$enum))
    stop("Parameter '", name, "' is outside its contract.", call. = FALSE)
  invisible(TRUE)
}

.dshpc_validate_runner_contracts <- function(config) {
  if (!is.null(config$params)) {
    .sdk_named_list(config$params, "params")
    lapply(config$params, .dshpc_validate_param_schema)
    if (!is.null(config$allowed_params) &&
        !setequal(config$allowed_params, names(config$params) %||% character()))
      stop("allowed_params must match the typed parameter contract.", call. = FALSE)
    config$allowed_params <- names(config$params) %||% character()
  }
  for (which in c("inputs", "outputs")) {
    contracts <- config[[which]] %||% list()
    .sdk_named_list(contracts, which)
    for (contract in contracts) {
      .sdk_named_list(contract, paste(which, "contract"))
      allowed <- if (which == "inputs") c("kind", "file", "required") else
        c("kind", "file", "schema", "required")
      if (length(setdiff(names(contract), allowed)))
        stop("Unknown ", which, " contract field.", call. = FALSE)
      .validate_identifier(contract$kind %||% "file", "Contract kind")
      .sdk_logical(contract$required %||% TRUE, "required")
      if (which == "outputs" || !is.null(contract$file)) .sdk_relative_file(contract$file)
      if (!is.null(contract$schema)) .validate_identifier(contract$schema, "Output schema")
    }
  }
  config
}

.dshpc_prepare_runner_request <- function(step, cfg, input_dir) {
  .validate_runner_params(step, cfg, 1L)
  artifacts <- step$artifacts %||% list()
  contracts <- cfg$inputs %||% list()
  .sdk_named_list(artifacts, "artifacts")
  unknown <- setdiff(names(artifacts), names(contracts))
  if (length(unknown)) stop("Undeclared runner input.", call. = FALSE)
  if (!dir.exists(input_dir) || .dshpc_path_is_symlink(input_dir))
    stop("Input staging directory is unavailable.", call. = FALSE)
  root <- normalizePath(input_dir, winslash = "/", mustWork = TRUE)
  sources <- list()
  for (name in names(artifacts)) {
    contract <- contracts[[name]]
    artifact <- artifacts[[name]]
    if (!is.null(artifact)) {
      .sdk_named_list(artifact, "Input artifact")
      if (!all(c("path", "kind", "sha256") %in% names(artifact)) ||
          length(setdiff(names(artifact), c("path", "kind", "sha256", "minimisation"))) ||
          !identical(artifact$kind, contract$kind %||% "file"))
        stop("Input artifact does not match its contract.", call. = FALSE)
      if (!is.null(artifact$minimisation)) {
        declaration <- artifact$minimisation
        .sdk_named_list(declaration, "Minimisation declaration")
        if (length(setdiff(names(declaration), c("applied", "crop"))))
          stop("Invalid minimisation declaration.", call. = FALSE)
        .sdk_logical(declaration$applied, "Minimisation applied")
        crop <- declaration$crop
        if (!is.null(crop)) {
          .sdk_named_list(crop, "Crop declaration")
          if (!setequal(names(crop), c("origin", "size")) ||
              !is.numeric(crop$origin) || !is.numeric(crop$size) ||
              !length(crop$origin) || length(crop$origin) != length(crop$size) ||
              anyNA(c(crop$origin, crop$size)) ||
              any(!is.finite(c(crop$origin, crop$size))) ||
              any(crop$origin < 0) || any(crop$size <= 0) ||
              !isTRUE(declaration$applied))
            stop("Invalid crop minimisation declaration.", call. = FALSE)
        }
      }
      sources[[name]] <- .sdk_regular_file(artifact$path)
    }
  }
  # Check the whole planned tree before reading manifests, hashing sources, or
  # making any copies. Per-source checks would miss aggregate byte/count limits.
  .dshpc_assert_artifact_budget(c(root, unname(unlist(sources))), "input")
  manifest_file <- file.path(root, "inputs.json")
  manifest <- if (file.exists(manifest_file)) {
    .sdk_regular_file(manifest_file)
    tryCatch(jsonlite::fromJSON(manifest_file, simplifyVector = FALSE),
      error = function(e) stop("Invalid staged input manifest.", call. = FALSE))
  } else list()
  inputs <- list()
  for (name in names(contracts)) {
    contract <- contracts[[name]]
    artifact <- artifacts[[name]]
    if (!is.null(artifact)) {
      source <- sources[[name]]
      hash <- digest::digest(file = source, algo = "sha256")
      if (!identical(hash, artifact$sha256))
        stop("Input content checksum does not match.", call. = FALSE)
      extension <- tools::file_ext(source)
      suffix <- if (grepl("^[A-Za-z0-9]{1,12}$", extension)) paste0(".", extension) else ""
      target <- file.path(root, paste0("input_", gsub("-", "", uuid::UUIDgenerate()), suffix))
      if (!file.copy(source, target, overwrite = FALSE)) stop("Input staging failed.", call. = FALSE)
      Sys.chmod(target, "0600")
      if (!identical(digest::digest(file = target, algo = "sha256"), hash))
        stop("Staged input content checksum does not match.", call. = FALSE)
    } else if (!is.null(manifest[[name]]$path)) {
      target <- manifest[[name]]$path
      # Paths in upstream manifests may precede the worker's copy into its
      # own request directory. Only the matching staged basename is used.
      target <- file.path(root, basename(target))
      target <- .sdk_regular_file(target)
      if (!startsWith(target, paste0(root, "/"))) stop("Input escaped staging.", call. = FALSE)
      hash <- digest::digest(file = target, algo = "sha256")
    } else if (!is.null(contract$file) && file.exists(file.path(root, contract$file))) {
      target <- .sdk_regular_file(file.path(root, contract$file))
      if (!startsWith(target, paste0(root, "/"))) stop("Input escaped staging.", call. = FALSE)
      hash <- digest::digest(file = target, algo = "sha256")
    } else {
      if (isTRUE(contract$required %||% TRUE)) stop("Required runner input is missing: ", name, call. = FALSE)
      next
    }
    inputs[[name]] <- list(path = target, kind = contract$kind %||% "file", sha256 = hash)
    if (!is.null(artifact$minimisation))
      inputs[[name]]$minimisation <- artifact$minimisation
  }
  list(schema_version = 1L, params = step$config %||% list(), inputs = inputs)
}

.dshpc_validate_output_contract <- function(output_dir, cfg) {
  contracts <- cfg$outputs %||% list()
  if (!length(contracts)) return(list())
  if (!dir.exists(output_dir) || .dshpc_path_is_symlink(output_dir))
    stop("Runner output directory is unavailable.", call. = FALSE)
  root <- normalizePath(output_dir, winslash = "/", mustWork = TRUE)
  out <- list()
  for (name in names(contracts)) {
    contract <- contracts[[name]]
    target <- file.path(root, contract$file)
    if (!file.exists(target)) {
      if (isTRUE(contract$required %||% TRUE)) stop("Required runner output is missing: ", name, call. = FALSE)
      next
    }
    target <- .sdk_regular_file(target)
    if (!startsWith(target, paste0(root, "/"))) stop("Output escaped its directory.", call. = FALSE)
    if (identical(contract$kind, "json") || grepl("\\.json$", contract$file, ignore.case = TRUE)) {
      tryCatch(jsonlite::fromJSON(target, simplifyVector = FALSE),
        error = function(e) stop("Runner JSON output is invalid.", call. = FALSE))
    }
    out[[name]] <- list(path = target, kind = contract$kind %||% "file",
      schema = contract$schema, sha256 = digest::digest(file = target, algo = "sha256"),
      size_bytes = unname(file.info(target)$size))
  }
  out
}
