test_that("catalogue ownership is persistent and rejects a different host", {
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home))
  on.exit(cleanup_test_home(home), add = TRUE)
  db <- dsHPC:::.db_connect()
  dsHPC:::.db_close(db)
  marker <- file.path(home, ".controller-host")
  expect_match(readLines(marker), "^[0-9a-f]{64}$")
  writeLines(strrep("f", 64), marker)
  expect_error(dsHPC:::.db_connect(), "another control host")
})

test_that("mount detection selects the longest path and decodes escaped spaces", {
  root <- tempfile("catalogue mount ")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE), add = TRUE)
  mounts <- file.path(root, "mountinfo")
  writeLines(c("1 0 0:1 / / rw - ext4 /dev/x rw",
    paste("2 1 0:2 /", gsub(" ", "\\040", root, fixed = TRUE),
      "rw - nfs4 host:/catalogue rw")), mounts)
  expect_identical(dsHPC:::.dshpc_mount_filesystem(root, mounts), "nfs4")
})

test_that("registry hashes bytes and directory membership before reuse", {
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home))
  on.exit(cleanup_test_home(home), add = TRUE)
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  spec <- make_test_spec()
  spec$visibility <- "global"
  dsHPC:::.store_create_job(db, "job_integrity", "owner", spec, 1L)
  root <- file.path(home, "artifacts", "job_integrity", "step_001", "output")
  dir.create(root, recursive = TRUE)
  path <- file.path(root, "result.txt")
  writeLines("first", path)
  dsHPC:::.db_register_output(db, "job_integrity", 1L, "result", "artifact_file", path)
  dsHPC:::.store_update_step(db, "job_integrity", 1L, state = "done",
    output_ref = "artifacts/job_integrity/step_001/output")
  expect_true(dsHPC:::.dshpc_verify_job_outputs(db, "job_integrity"))
  row <- as.list(DBI::dbGetQuery(db, "SELECT * FROM outputs")[1, ])
  expect_match(row$content_sha256, "^[0-9a-f]{64}$")
  expect_match(row$manifest_json, '"version":1', fixed = TRUE)
  writeLines("other", path)
  expect_error(dsHPC:::.dshpc_verify_output(row), "integrity check failed")
  expect_false(dsHPC:::.dshpc_verify_job_outputs(db, "job_integrity"))
  expect_error(dsHPC:::.prepare_deduplicated_job_clone(db, "job_integrity"),
    "integrity check failed")
  writeLines("first", path)
  writeLines("unregistered", file.path(root, "new.txt"))
  expect_false(dsHPC:::.dshpc_verify_job_outputs(db, "job_integrity"))
})

test_that("unhashed legacy content and hardlinks fail closed", {
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home))
  on.exit(cleanup_test_home(home), add = TRUE)
  path <- file.path(home, "artifacts", "job_integrity", "out.txt")
  dir.create(dirname(path), recursive = TRUE)
  writeLines("original", path)
  expect_error(dsHPC:::.dshpc_verify_output(list(job_id = "job_integrity",
    path_or_ref = path, content_sha256 = NA_character_)), "recompute")
  link <- paste0(path, ".link")
  expect_true(file.link(path, link))
  expect_error(dsHPC:::.dshpc_content_manifest(path), "private regular files")
})

test_that("native digest comparison checks every byte", {
  first <- as.raw(seq_len(32))
  expect_true(.Call(dsHPC:::C_dshpc_constant_time_equal, first, first))
  for (i in seq_len(32)) {
    other <- first
    other[i] <- as.raw(0)
    expect_false(.Call(dsHPC:::C_dshpc_constant_time_equal, first, other))
  }
  expect_error(.Call(dsHPC:::C_dshpc_constant_time_equal, first, first[-1]),
    "SHA-256")
})

test_that("admin rotation accepts live hashes only and never the padding key", {
  home <- setup_test_home()
  path <- file.path(home, "operator-keys.json")
  withr::local_options(list(dshpc.home = home, dshpc.admin_key_file = path,
    dshpc.admin_auth_limit = 60L))
  on.exit(cleanup_test_home(home), add = TRUE)
  key <- function(value, expiry = NULL) list(
    sha256 = digest::digest(value, "sha256", serialize = FALSE), expires_at = expiry)
  write_keys <- function(keys) {
    jsonlite::write_json(list(schema_version = 1L, keys = keys), path,
      auto_unbox = TRUE, null = "null")
    Sys.chmod(path, "0600")
  }
  write_keys(list(key("new-key"), key("old-key", "2999-01-01T00:00:00Z")))
  expect_true(dsHPC:::.verify_admin_key("new-key"))
  expect_true(dsHPC:::.verify_admin_key("old-key"))
  write_keys(list(key("new-key"), key("old-key", "2000-01-01T00:00:00Z")))
  expect_error(dsHPC:::.verify_admin_key("old-key"), "invalid admin_key")
  expect_error(dsHPC:::.verify_admin_key("dshpc:disabled-admin-key"), "invalid admin_key")
  expect_error(dsHPC:::.verify_admin_key(c("new-key", "old-key")), "required")
  Sys.chmod(path, "0644")
  expect_error(dsHPC:::.verify_admin_key("new-key"), "private bounded")
})

test_that("admin attempt limit is durable and resets in the next window", {
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home, dshpc.admin_key_file = NULL,
    dshpc.admin_key = "correct", dshpc.admin_auth_limit = 2L))
  on.exit(cleanup_test_home(home), add = TRUE)
  expect_error(dsHPC:::.verify_admin_key("bad"), "invalid admin_key")
  expect_error(dsHPC:::.verify_admin_key("bad"), "invalid admin_key")
  expect_error(dsHPC:::.verify_admin_key("correct"), "rate limit exceeded")
  db <- dsHPC:::.db_connect()
  DBI::dbExecute(db, "UPDATE admin_auth_rate SET window_start = 0")
  dsHPC:::.db_close(db)
  expect_true(dsHPC:::.verify_admin_key("correct"))
})
