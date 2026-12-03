test_that("configuration parsing agrees across environment, options and YAML", {
  withr::local_envvar(c(DSHPC_CONFIG_FILE = NA, DSHPC_MAX_PARALLEL_STEPS = "2",
    DSHPC_EXTERNAL_ENFORCE_LOCAL_RESOURCES = "TRUE", DSHPC_WORKER_AUTOSTART = "false"))
  withr::local_options(list(dshpc.config_file = NULL, dshpc.max_parallel_steps = NULL,
    dshpc.external_enforce_local_resources = NULL, dshpc.worker_autostart = NULL))
  settings <- dsHPC:::.dshpc_settings()
  expect_identical(settings$max_parallel_steps, 2L)
  expect_true(settings$external_enforce_local_resources)
  expect_false(settings$worker_autostart)
  expect_false(dsHPC:::.dshpc_should_autostart_worker())
  withr::local_options(dshpc.max_parallel_steps = "3")
  expect_identical(dsHPC:::.dshpc_settings()$max_parallel_steps, 3L)
  path <- tempfile(fileext = ".yml")
  on.exit(unlink(path), add = TRUE)
  yaml::write_yaml(list(schema_version = 1L, mode = "development",
    max_parallel_steps = "4", worker_autostart = FALSE), path)
  withr::local_options(list(dshpc.config_file = path,
    dshpc.external_enforce_local_resources = TRUE))
  withr::local_envvar(c(DSHPC_SLURM_PARTITION = "must-not-inherit",
    DSHPC_UNITS_FILE = "/must-not-inherit/units.yml"))
  expect_identical(dsHPC:::.dshpc_settings()$max_parallel_steps, 4L)
  expect_false(dsHPC:::.dshpc_settings()$external_enforce_local_resources)
  expect_identical(dsHPC:::.dshpc_settings()$slurm_partition, "")
  expect_error(dsHPC:::.dshpc_units_file(), "not configured")
  expect_match(dsHPC:::.dshpc_config_identity(), "^[0-9a-f]{64}$")
})

test_that("ambiguous and unbounded options fail before use", {
  parse <- dsHPC:::.dshpc_parse_option
  for (value in list(Inf, NA, -1, 0, "two", "2.5", c(1, 2)))
    expect_error(parse("max_parallel_steps", value), "must be")
  for (value in list("yes", "FALSE-ish", NA, c(TRUE, FALSE)))
    expect_error(parse("worker_autostart", value), "must be")
  for (name in c("max_jobs_global", "max_jobs_per_user", "max_queued_jobs_global"))
    expect_error(parse(name, Inf), "finite")
  expect_identical(parse("queue_visibility", "scoped"), "scoped")
  expect_error(parse("queue_visibility", "private"), "shared or scoped")
  expect_error(parse("container_network", ""), "none or host")
  expect_error(parse("container_pull", "unbounded"), "missing or always or never")
  expect_error(parse("backend_request_optional_gpus", "typo"), "auto or always or never")
  path <- tempfile(fileext = ".yml")
  on.exit(unlink(path), add = TRUE)
  yaml::write_yaml(list(schema_version = 1L, misspelt_option = TRUE), path)
  withr::local_options(dshpc.config_file = path)
  expect_error(dsHPC:::.dshpc_load_config(), "Unknown operator")
})

test_that("disabled autostart does not launch and explicit worker needs a file", {
  withr::local_envvar(c(DSHPC_CONFIG_FILE = NA, DSHPC_FORCE_AUTOSTART = "1"))
  withr::local_options(list(dshpc.config_file = NULL, dshpc.worker_autostart = FALSE))
  expect_false(dsHPC:::.dshpc_worker_start(explicit = FALSE))
  expect_error(dsHPC:::.dshpc_worker_start(), "explicit DSHPC_CONFIG_FILE")
})

test_that("worker registration records and enforces the operator identity", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  path <- file.path(home, "config.yml")
  yaml::write_yaml(list(schema_version = 1L, home = home,
    runtime_revision = strrep("d", 64), worker_autostart = FALSE), path)
  withr::local_options(dshpc.config_file = path)
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  dsHPC:::.scheduler_renew_worker_leader(db, worker_id = "test-worker",
    resources = list(memory_mb = 100L, cpu_slots = 1L))
  expect_true(dsHPC:::.dshpc_assert_worker_config(db))
  yaml::write_yaml(list(schema_version = 1L, home = home,
    runtime_revision = strrep("d", 64), worker_autostart = FALSE,
    max_parallel_steps = 1L), path)
  expect_error(dsHPC:::.dshpc_assert_worker_config(db), "identity differs")
})

test_that("artifact budgets reject excessive content and unsafe trees", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  withr::local_options(list(dshpc.home = home, dshpc.max_input_bytes = 16,
    dshpc.max_output_bytes = 16, dshpc.max_artifact_files = 4L))
  data <- file.path(home, "data")
  dir.create(data)
  writeLines("small", file.path(data, "a"))
  expect_true(dsHPC:::.dshpc_assert_artifact_budget(data, "input"))
  writeLines(strrep("x", 32), file.path(data, "b"))
  expect_error(dsHPC:::.dshpc_assert_artifact_budget(data, "output"), "byte quota")
  unlink(file.path(data, "b"))
  for (name in c("b", "c", "d")) file.create(file.path(data, name))
  expect_error(dsHPC:::.dshpc_assert_artifact_budget(data), "file-count")
  unlink(file.path(data, c("b", "c", "d")))
  if (file.symlink(file.path(data, "a"), file.path(data, "link")))
    expect_error(dsHPC:::.dshpc_assert_artifact_budget(data), "symlink")
  unlink(file.path(data, "link"))
  withr::local_options(dshpc.min_free_disk_bytes = 1e18)
  expect_error(dsHPC:::.dshpc_check_disk_budget(), "watermark")
})
