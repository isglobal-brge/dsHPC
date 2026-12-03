# Actual submit/worker/reap path, using separate processes and transport folders.
# Confidential mode in this file is SIMULATED / NO HARDWARE CONFIDENTIALITY.
for (delegation_test_mode in c("trusted", "confidential")) local({
  mode <- delegation_test_mode
  test_that(paste("external submission through SDK verifies", mode, "results before registration"), {
    home <- setup_test_home()
    on.exit(cleanup_test_home(home))
    fixture <- setup_signed_test_policy(home, mode = mode)
    scripts <- normalizePath(testthat::test_path("..", "delegation"))
    submit <- file.path(home, "test-submit")
    status <- file.path(home, "test-status")
    writeLines(c("#!/bin/sh", "set -eu", paste("exec", shQuote(fixture$python),
      shQuote(file.path(scripts, "integration_submit.py")), "--policy", shQuote(fixture$policy_file),
      "--module", shQuote(system.file("delegation", package = "dsHPC")),
      "--identities", shQuote(fixture$identity_dir))), submit)
    writeLines(c("#!/bin/sh", "echo SUCCEEDED 0"), status)
    Sys.chmod(c(submit, status), "0700")
    withr::local_options(list(dshpc.home = home, dshpc.mode = "development",
      dshpc.worker_autostart = FALSE, dshpc.executor_backend = "external",
      dshpc.external_submit_cmd = submit, dshpc.external_status_cmd = status,
      dshpc.max_retries = 0L, dshpc.backend_command_timeout_secs = 30))
    runner <- dsHPC::ds_runner("delegation_integration", command = fixture$python,
      args = c(file.path(scripts, "tiny_runner.py"), "{request_file}"),
      params = list(scale = dsHPC::ds_param("integer", min = 1, max = 10)),
      inputs = list(numbers = dsHPC::ds_input("numbers")),
      outputs = list(result = dsHPC::ds_output("result.json", kind = "summary")),
      resources = list(memory_mb = 64L, cpu_slots = 1L), timeout_secs = 30)
    trusted_hpc_call(dsHPC::register_dshpc_runner, runner)
    source <- file.path(home, "private-patient-filename.json")
    writeLines(jsonlite::toJSON(0:100), source)
    job <- dsHPC::ds_job(label = "dsHPC_integration", steps = list(dsHPC::ds_step_run_artifact(
      "delegation_integration", params = list(scale = 2L),
      artifacts = list(numbers = dsHPC::ds_input_file(source, kind = "numbers")))))
    submitted <- trusted_hpc_call(dsHPC::ds_submit, job)
    db <- dsHPC:::.db_connect()
    on.exit(dsHPC:::.db_close(db), add = TRUE)
    dsHPC:::.worker_dispatch(db)
    step_dir <- file.path(home, "artifacts", submitted$job_id, "step_001")
    expect_true(file.exists(file.path(step_dir, "delegation-result.json")))
    dsHPC:::.worker_reap(db)
    expect_equal(dsHPC:::.store_get_job(db, submitted$job_id)$state, "FINISHED")
    rows <- DBI::dbGetQuery(db, "SELECT * FROM outputs WHERE job_id = ? AND kind = 'artifact_file'",
      params = list(submitted$job_id))
    expect_equal(nrow(rows), 1L)
    expect_equal(jsonlite::fromJSON(rows$path_or_ref[[1]])$sum, 10100)
    expect_match(rows$content_sha256[[1]], "^[0-9a-f]{64}$")
    expect_match(rows$path_or_ref[[1]], "verified_step_001")
    expect_error(dsHPC:::.dshpc_verify_delegated_result(db, submitted$job_id, 1L, step_dir), "already accepted")
    expect_equal(DBI::dbGetQuery(db, "SELECT count(*) n FROM delegation_acceptances WHERE job_id = ?",
      params = list(submitted$job_id))$n, 1L)

    provenance <- dsHPC:::.dshpc_provenance_snapshot(db, submitted$job_id,
      "dsHPC_integration", list(), NULL)
    expect_true(dsHPC::ds_input_file(source, "numbers")$sha256 %in%
      vapply(provenance$inputs, `[[`, character(1), "sha256"))
    expect_true(digest::digest(file = rows$path_or_ref[[1]], algo = "sha256") %in%
      vapply(provenance$outputs, `[[`, character(1), "sha256"))
    expect_length(provenance$parameters, 0L)
    expect_length(provenance$runners, 1L)

    # A changed live runner contract cannot reinterpret an already signed output.
    stale <- trusted_hpc_call(dsHPC::ds_submit, job)
    dsHPC:::.worker_dispatch(db)
    changed <- runner
    changed$outputs$result$kind <- "changed_summary"
    trusted_hpc_call(dsHPC::register_dshpc_runner, changed, overwrite = TRUE)
    dsHPC:::.worker_reap(db)
    expect_equal(dsHPC:::.store_get_job(db, stale$job_id)$state, "FAILED")
    expect_equal(DBI::dbGetQuery(db, "SELECT count(*) n FROM outputs WHERE job_id = ? AND kind = 'artifact_file'",
      params = list(stale$job_id))$n, 0L)
    trusted_hpc_call(dsHPC::register_dshpc_runner, runner, overwrite = TRUE)

    # A second completed transport has altered bytes before reaping. It cannot register.
    attacked <- trusted_hpc_call(dsHPC::ds_submit, job)
    dsHPC:::.worker_dispatch(db)
    attacked_dir <- file.path(home, "artifacts", attacked$job_id, "step_001")
    output <- file.path(attacked_dir, "output")
    paths <- list.files(output, full.names = TRUE)
    expect_gt(length(paths), 0L)
    writeBin(charToRaw("tampered"), paths[[1]])
    dsHPC:::.worker_reap(db)
    expect_equal(dsHPC:::.store_get_job(db, attacked$job_id)$state, "FAILED")
    expect_equal(DBI::dbGetQuery(db, "SELECT count(*) n FROM outputs WHERE job_id = ? AND kind = 'artifact_file'",
      params = list(attacked$job_id))$n, 0L)
  })
})


test_that("a confidential policy cannot silently execute on embedded backend", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home))
  fixture <- setup_signed_test_policy(home, mode = "confidential")
  withr::local_options(list(dshpc.home = home, dshpc.mode = "development",
    dshpc.worker_autostart = FALSE, dshpc.executor_backend = "embedded"))
  runner <- dsHPC::ds_runner("must_delegate", command = "/usr/bin/true",
    args = "{request_file}", outputs = list())
  trusted_hpc_call(dsHPC::register_dshpc_runner, runner)
  job <- dsHPC::ds_job(label = "dsHPC_integration", steps = list(dsHPC::ds_step_run_artifact("must_delegate")))
  expect_error(trusted_hpc_call(dsHPC::ds_submit, job), "embedded execution is refused")
  # The guard consumes the resolved per-job settings, so an external unit stays valid.
  expect_true(dsHPC:::.dshpc_assert_delegation_policy(job, settings = list(executor_backend = "external")))
  expect_error(dsHPC:::.dshpc_assert_delegation_policy(job, settings = list(executor_backend = "embedded")),
    "embedded execution is refused")
  policy <- jsonlite::fromJSON(fixture$policy_file, simplifyVector = FALSE)
  policy$mode <- "trusted"
  writeLines(jsonlite::toJSON(policy, auto_unbox = TRUE), fixture$policy_file)
  submitted <- trusted_hpc_call(dsHPC::ds_submit, job)
  policy$mode <- "confidential"
  writeLines(jsonlite::toJSON(policy, auto_unbox = TRUE), fixture$policy_file)
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  dsHPC:::.worker_dispatch(db)
  expect_equal(dsHPC:::.store_get_job(db, submitted$job_id)$state, "FAILED")
  expect_equal(DBI::dbGetQuery(db, "SELECT count(*) n FROM outputs WHERE job_id = ?",
    params = list(submitted$job_id))$n, 0L)
})
