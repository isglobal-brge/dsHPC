# Module: Package Hooks + Core Utilities
# No daemon start here. Worker is external (systemd/Docker).

`%||%` <- function(x, y) if (is.null(x)) y else x

# Package-level environment (plugin registries, cached connections)
.dshpc_env <- new.env(parent = emptyenv())

# Publisher plugin registry
.dshpc_env$.publishers <- list()

#' @keywords internal
.onLoad <- function(libname, pkgname) {
  resourcer::registerResourceResolver(DsHpcUnitResourceResolver$new())
  # Ensure DSHPC_HOME exists with required subdirectories.
  # The configure script should create these during R CMD INSTALL,
  # but Opal/Rock API installs may skip configure scripts entirely.
  # This fallback creates the structure at package load time.
  home <- .dshpc_option("home", "/srv/dshpc")
  subdirs <- c("artifacts", "runners", "publish", "staging", "locks")
  if (!.dshpc_path_is_symlink(home)) {
    for (d in c(home, file.path(home, subdirs))) {
      if (.dshpc_path_is_symlink(d)) next
      if (!dir.exists(d)) {
        tryCatch(
          .dshpc_with_private_umask(
            dir.create(d, recursive = TRUE, showWarnings = FALSE,
                       mode = "0770")),
          error = function(e) NULL
        )
      }
      if (dir.exists(d) && !.dshpc_path_is_symlink(d)) {
        tryCatch(Sys.chmod(d, "0770", use_umask = FALSE),
          error = function(e) NULL)
      }
    }
  }
  tryCatch(
    .dshpc_remediate_permissions(
      home,
      as.character(utils::packageVersion(pkgname, lib.loc = libname))
    ),
    error = function(e) NULL
  )
  tryCatch({
    db <- .db_connect()
    .db_close(db)
  }, error = function(e) NULL)
  tryCatch(.dshpc_sync_runner_registries(force = TRUE), error = function(e) NULL)
  if (.dshpc_should_autostart_worker()) {
    tryCatch(.dshpc_worker_start(explicit = FALSE), error = function(e) NULL)
  }
  invisible(NULL)
}

#' @keywords internal
.onAttach <- function(libname, pkgname) {
  resourcer::registerResourceResolver(DsHpcUnitResourceResolver$new())
}

#' @keywords internal
.onUnload <- function(libpath) {
  tryCatch(
    resourcer::unregisterResourceResolver("DsHpcUnitResourceResolver"),
    error = function(e) NULL)
}

#' @keywords internal
.dshpc_should_autostart_worker <- function() {
  mode <- .dshpc_option("worker_autostart", FALSE)
  if (isFALSE(mode)) return(FALSE)
  if (identical(Sys.getenv("DSHPC_WORKER", unset = ""), "1")) return(FALSE)
  if (identical(Sys.getenv("DSHPC_DISABLE_AUTOSTART", unset = ""), "1")) return(FALSE)
  if (nzchar(Sys.getenv("_R_CHECK_PACKAGE_NAME_", unset = ""))) return(FALSE)
  if (nzchar(Sys.getenv("TESTTHAT", unset = ""))) return(FALSE)
  home <- .dshpc_home(must_exist = FALSE)
  if (is.null(home) || !dir.exists(home) || file.access(home, mode = 2) != 0)
    return(FALSE)
  if (isTRUE(mode)) return(TRUE)
  if (is.character(mode) && identical(mode, "true")) return(TRUE)
  if (identical(Sys.getenv("DSHPC_FORCE_AUTOSTART", unset = ""), "1"))
    return(TRUE)
  cmdline <- paste(commandArgs(FALSE), collapse = " ")
  grepl("Rserve|rock", cmdline, ignore.case = TRUE)
}

# --- Core utilities ---

#' @keywords internal
.dshpc_home <- function(must_exist = TRUE) {
  home <- .dshpc_option("home", "/srv/dshpc")
  if (must_exist && !dir.exists(home)) {
    stop("dsHPC storage is unavailable.", call. = FALSE)
  }
  home
}

#' @keywords internal
.dshpc_option <- function(name, default = NULL) {
  config <- .dshpc_load_config()
  if (!is.null(config)) {
    value <- config$values[[name]] %||% default
  } else {
    value <- getOption(paste0("dshpc.", name), NULL)
    if (is.null(value)) value <- getOption(paste0("default.dshpc.", name), NULL)
    if (is.null(value)) {
      env_name <- paste0("DSHPC_", toupper(gsub("[^A-Za-z0-9]+", "_", name)))
      env_value <- Sys.getenv(env_name, unset = NA_character_)
      if (!is.na(env_value) && nzchar(env_value)) value <- env_value
    }
    value <- value %||% default
  }
  .dshpc_parse_option(name, value, default)
}

#' Evaluate one storage operation with owner/group-only default permissions
#' @keywords internal
.dshpc_with_private_umask <- function(expr) {
  old <- Sys.umask("0007")
  on.exit(Sys.umask(old), add = TRUE)
  force(expr)
}

# Repair legacy storage permissions once for each installed dsHPC version.
# Traversal is deliberately one directory at a time so symlinked directories
# can be excluded before dir.exists() or list.files() would follow them.
.dshpc_remediate_permissions <- function(home, version) {
  if (!dir.exists(home) || .dshpc_path_is_symlink(home)) {
    return(invisible(FALSE))
  }

  marker <- file.path(
    home,
    paste0(".permissions-remediated-",
           gsub("[^A-Za-z0-9_.-]", "_", version))
  )
  if (file.exists(marker) && !dir.exists(marker) &&
      !.dshpc_path_is_symlink(marker)) {
    return(invisible(TRUE))
  }

  complete <- TRUE
  directories <- home
  next_directory <- 1L
  while (next_directory <= length(directories)) {
    directory <- directories[[next_directory]]
    next_directory <- next_directory + 1L
    if (.dshpc_path_is_symlink(directory)) next

    changed <- tryCatch(
      Sys.chmod(directory, "0770", use_umask = FALSE),
      error = function(e) FALSE
    )
    complete <- complete && isTRUE(changed)

    entries <- tryCatch(
      list.files(directory, all.files = TRUE, full.names = TRUE,
                 no.. = TRUE),
      warning = function(w) {
        complete <<- FALSE
        character(0)
      },
      error = function(e) {
        complete <<- FALSE
        character(0)
      }
    )
    for (entry in entries) {
      if (.dshpc_path_is_symlink(entry)) next
      if (dir.exists(entry)) {
        directories <- c(directories, entry)
      } else if (file.exists(entry)) {
        changed <- tryCatch(
          Sys.chmod(entry, "0660", use_umask = FALSE),
          error = function(e) FALSE
        )
        complete <- complete && isTRUE(changed)
      }
    }
  }

  if (!complete || file.exists(marker) ||
      .dshpc_path_is_symlink(marker)) {
    return(invisible(FALSE))
  }

  marker_tmp <- tempfile(".permissions-remediated-", tmpdir = home)
  on.exit(unlink(marker_tmp), add = TRUE)
  written <- tryCatch(
    .dshpc_with_private_umask({
      writeLines(version, marker_tmp, useBytes = TRUE)
      TRUE
    }),
    error = function(e) FALSE
  )
  if (!isTRUE(written) ||
      !isTRUE(tryCatch(Sys.chmod(marker_tmp, "0660", use_umask = FALSE),
                       error = function(e) FALSE)) ||
      file.exists(marker) || .dshpc_path_is_symlink(marker)) {
    return(invisible(FALSE))
  }

  invisible(isTRUE(file.rename(marker_tmp, marker)))
}

#' Deserialize B64/JSON argument from Opal transport
#' @keywords internal
.ds_arg <- function(x) {
  if (is.character(x) && length(x) == 1) {
    if (startsWith(x, "B64:")) {
      b64 <- substring(x, 5)
      b64 <- gsub("-", "+", b64)
      b64 <- gsub("_", "/", b64)
      pad <- (4 - nchar(b64) %% 4) %% 4
      if (pad > 0) b64 <- paste0(b64, strrep("=", pad))
      json <- rawToChar(jsonlite::base64_dec(b64))
      return(jsonlite::fromJSON(json, simplifyVector = FALSE))
    }
    if (nchar(x) > 0 && substr(x, 1, 1) %in% c("{", "[")) {
      return(jsonlite::fromJSON(x, simplifyVector = FALSE))
    }
  }
  x
}

#' Get owner identity
#'
#' In Opal/Rock, the DataSHIELD session user identity is NOT available
#' in the R process environment (Rock authenticates with its own internal
#' user, not the Opal user). Therefore, the client must pass the owner_id
#' as part of the job spec (.owner field). This function provides fallbacks
#' for DSLite and local testing.
#'
#' @param spec_owner Character or NULL; owner from the job spec (.owner field).
#' @keywords internal
.get_owner_id <- function(spec_owner = NULL) {
  # Best: stable owner authorized and injected by the domain server package.
  if (!is.null(spec_owner) && nzchar(spec_owner)) return(spec_owner)
  # DSLite / local fallback
  owner <- Sys.getenv("USER", unset = "")
  if (nzchar(owner)) return(owner)
  "anonymous"
}

#' Validate path-safe identifier
#' @keywords internal
.validate_identifier <- function(x, field_name) {
  if (!is.character(x) || length(x) != 1 || !nzchar(x))
    stop(field_name, " must be a non-empty string.", call. = FALSE)
  if (grepl("\\.\\.", x))
    stop(field_name, " must not contain '..'.", call. = FALSE)
  if (!grepl("^[a-zA-Z0-9][a-zA-Z0-9_.-]*$", x))
    stop(field_name, " contains invalid characters.", call. = FALSE)
  x
}

#' Check DSHPC_HOME directories and permissions.
#' @keywords internal
.dshpc_home_health <- function() {
  home <- .dshpc_home(must_exist = FALSE)
  subdirs <- c("runners", "artifacts", "publish", "staging")
  paths <- c(home, file.path(home, subdirs))
  names(paths) <- c("home", subdirs)
  rows <- lapply(names(paths), function(nm) {
    path <- paths[[nm]]
    data.frame(
      name = nm,
      path = path,
      exists = !is.null(path) && dir.exists(path),
      writable = !is.null(path) && dir.exists(path) &&
        file.access(path, mode = 2) == 0,
      stringsAsFactors = FALSE
    )
  })
  do.call(rbind, rows)
}

#' Generate unique job ID (UUIDv4, 122 bits entropy)
#' @keywords internal
.generate_job_id <- function() {
  paste0("job_", uuid::UUIDgenerate())
}

#' Check if PID is alive
#'
#' Uses /proc filesystem (Linux) as primary check, falls back to
#' kill(pid, 0) signal. The /proc check is more reliable in containers
#' where tools::pskill can return success for zombie/dead PIDs.
#'
#' @keywords internal
.pid_is_alive <- function(pid) {
  if (is.null(pid) || is.na(pid)) return(FALSE)
  pid <- as.integer(pid)

  # Primary: check /proc/<pid>/status (Linux containers)
  proc_path <- paste0("/proc/", pid, "/status")
  if (file.exists(proc_path)) {
    # Process exists -- but check if zombie
    status_lines <- tryCatch(readLines(proc_path, warn = FALSE),
                              error = function(e) character(0))
    state_line <- grep("^State:", status_lines, value = TRUE)
    if (length(state_line) > 0 && grepl("Z \\(zombie\\)", state_line[1]))
      return(FALSE)
    return(TRUE)
  }

  # /proc not available or PID not there -- process is dead
  if (dir.exists("/proc")) return(FALSE)

  # Non-Linux fallback: use kill -0 when available. tools::pskill() returns
  # FALSE without raising on some platforms, so do not treat a clean return as
  # proof that the process exists.
  kill <- Sys.which("kill")
  if (nzchar(kill)) {
    status <- tryCatch(
      .dshpc_system2(kill, c("-0", as.character(pid)), stdout = FALSE, stderr = FALSE),
      error = function(e) 1L)
    return(identical(as.integer(status), 0L))
  }

  isTRUE(tryCatch(tools::pskill(pid, signal = 0L), error = function(e) FALSE))
}
