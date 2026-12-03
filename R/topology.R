# SQLite WAL is a single-host control plane. Artifact storage is separate.
.dshpc_catalogue_host <- function() {
  # Prefer a host hardware id over a container hostname or image machine-id.
  candidates <- c("/sys/devices/virtual/dmi/id/product_uuid", "/etc/machine-id",
    "/proc/sys/kernel/random/boot_id")
  for (candidate in candidates) {
    if (!file.exists(candidate)) next
    value <- tryCatch(suppressWarnings(trimws(readLines(candidate, n = 1L, warn = FALSE))),
      error = function(e) character())
    if (length(value) == 1L && nzchar(value)) {
      return(digest::digest(paste(candidate, value), "sha256", serialize = FALSE))
    }
  }
  value <- .dshpc_option("sqlite_host_id", NULL)
  if (!is.character(value) || length(value) != 1L || is.na(value) ||
      nchar(value) < 16L) {
    stop("Cannot identify the SQLite control host; configure sqlite_host_id.",
      call. = FALSE)
  }
  digest::digest(value, "sha256", serialize = FALSE)
}

.dshpc_mount_filesystem <- function(path, mountinfo = "/proc/self/mountinfo") {
  if (!file.exists(mountinfo)) return(NULL)
  lines <- readLines(mountinfo, warn = FALSE)
  path <- normalizePath(path, winslash = "/", mustWork = TRUE)
  found <- list()
  for (line in lines) {
    parts <- strsplit(line, " - ", fixed = TRUE)[[1]]
    if (length(parts) != 2L) next
    fields <- strsplit(parts[[1]], " ", fixed = TRUE)[[1]]
    if (length(fields) < 5L) next
    mount <- fields[[5]]
    for (esc in c("040", "011", "012", "134")) {
      mount <- gsub(paste0("\\", esc),
        intToUtf8(strtoi(esc, base = 8L)), mount, fixed = TRUE)
    }
    if (identical(mount, "/") || identical(path, mount) ||
        startsWith(path, paste0(mount, "/"))) {
      found[[length(found) + 1L]] <- list(mount = mount,
        type = strsplit(parts[[2]], " ", fixed = TRUE)[[1]][[1]])
    }
  }
  if (!length(found)) return(NULL)
  found[[which.max(vapply(found, function(x) nchar(x$mount), integer(1)))]]$type
}

.dshpc_assert_local_catalogue <- function(home) {
  paths <- c(home, file.path(home, c("dshpc.sqlite", "dshpc.sqlite-wal",
    "dshpc.sqlite-shm", ".controller-host")))
  if (any(.dshpc_path_is_symlink(paths))) {
    stop("SQLite control storage must not be symlinked.", call. = FALSE)
  }
  filesystem <- .dshpc_mount_filesystem(home)
  if (is.null(filesystem)) filesystem <- .dshpc_option("sqlite_filesystem", NULL)
  local_types <- c("ext2", "ext3", "ext4", "xfs", "btrfs", "zfs", "overlay",
    "tmpfs", "ramfs", "ufs", "apfs", "hfs", "hfsplus", "ntfs", "aufs")
  if (length(filesystem) != 1L || is.na(filesystem) ||
      !filesystem %in% local_types) {
    stop("SQLite WAL requires a detected local filesystem on one control host.",
      call. = FALSE)
  }
  host <- .dshpc_catalogue_host()
  marker <- file.path(home, ".controller-host")
  lock <- file.path(home, ".controller-host.lock")
  deadline <- Sys.time() + 5
  while (!dir.create(lock, showWarnings = FALSE, mode = "0700")) {
    if (Sys.time() >= deadline) {
      stop("SQLite control-host ownership is busy; retry after operator inspection.",
        call. = FALSE)
    }
    Sys.sleep(0.02)
  }
  on.exit(unlink(lock, recursive = TRUE), add = TRUE)
  if (file.exists(marker)) {
    recorded <- readLines(marker, warn = FALSE)
    if (!identical(recorded, host)) {
      stop("SQLite catalogue belongs to another control host. Use one controller.",
        call. = FALSE)
    }
  } else {
    temporary <- tempfile(".controller-host-", tmpdir = home)
    on.exit(unlink(temporary), add = TRUE)
    .dshpc_with_private_umask(writeLines(host, temporary))
    Sys.chmod(temporary, "0600")
    if (!file.rename(temporary, marker)) stop("Cannot claim SQLite control host.",
      call. = FALSE)
  }
  invisible(TRUE)
}
