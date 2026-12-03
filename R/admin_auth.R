.dshpc_admin_key_hashes <- function() {
  path <- .dshpc_option("admin_key_file", NULL)
  if (is.character(path) && length(path) == 1L && !is.na(path) && nzchar(path)) {
    if (!file.exists(path) || .dshpc_path_is_symlink(path) || dir.exists(path))
      stop("Admin key configuration is unavailable.", call. = FALSE)
    info <- file.info(path)
    if (info$size > 16384 ||
        bitwAnd(as.integer(info$mode), as.integer(as.octmode("0077"))) != 0L) {
      stop("Admin key configuration must be a private bounded file (0600).",
        call. = FALSE)
    }
    document <- tryCatch(jsonlite::read_json(path, simplifyVector = FALSE),
      error = function(e) NULL)
    keys <- document$keys
    if (!is.list(keys) || !length(keys) || length(keys) > 2L ||
        !identical(document$schema_version, 1L)) {
      stop("Admin key configuration is invalid.", call. = FALSE)
    }
    hashes <- lapply(keys, function(key) {
      if (!is.list(key) || !is.character(key$sha256) ||
          length(key$sha256) != 1L || is.na(key$sha256) ||
          !grepl("^[0-9a-f]{64}$", key$sha256))
        stop("Admin key configuration is invalid.", call. = FALSE)
      if (!is.null(key$expires_at)) {
        expiry <- suppressWarnings(as.POSIXct(key$expires_at,
          format = "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"))
        if (length(expiry) != 1L || is.na(expiry))
          stop("Admin key expiry is invalid.", call. = FALSE)
        if (expiry <= Sys.time()) return(NULL)
      }
      as.raw(strtoi(substring(key$sha256, seq(1L, 63L, 2L),
        seq(2L, 64L, 2L)), base = 16L))
    })
    return(Filter(Negate(is.null), hashes))
  }
  # Compatibility for operator-only profiles. New deployments use a rotating
  # hash file so plaintext credentials do not enter effective configuration.
  key <- .dshpc_option("admin_key", NULL)
  if (is.null(key) || identical(key, "")) return(list())
  if (!is.character(key) || length(key) != 1L || is.na(key) ||
      nchar(key, type = "bytes") > 4096L)
    stop("Admin key configuration is invalid.", call. = FALSE)
  list(digest::digest(key, "sha256", serialize = FALSE, raw = TRUE))
}

.dshpc_admin_rate_limit <- function() {
  limit <- .dshpc_option("admin_auth_limit", 60L)
  if (!is.numeric(limit) || length(limit) != 1L || !is.finite(limit) ||
      limit < 1L || limit > 10000L || limit != floor(limit))
    stop("Admin authentication rate limit is invalid.", call. = FALSE)
  db <- .db_connect()
  on.exit(.db_close(db), add = TRUE)
  window <- floor(as.numeric(Sys.time()) / 60)
  DBI::dbExecute(db, "BEGIN IMMEDIATE")
  on.exit(tryCatch(DBI::dbExecute(db, "ROLLBACK"), error = function(e) NULL),
    add = TRUE)
  DBI::dbExecute(db, "INSERT INTO admin_auth_rate(scope, window_start, attempts)
    VALUES('operator', ?, 1) ON CONFLICT(scope) DO UPDATE SET
    attempts = CASE WHEN window_start = excluded.window_start
      THEN attempts + 1 ELSE 1 END, window_start = excluded.window_start",
    params = list(window))
  attempts <- DBI::dbGetQuery(db,
    "SELECT attempts FROM admin_auth_rate WHERE scope = 'operator'")$attempts[1]
  DBI::dbExecute(db, "COMMIT")
  if (attempts > limit) stop("Admin authentication rate limit exceeded.",
    call. = FALSE)
  invisible(TRUE)
}
