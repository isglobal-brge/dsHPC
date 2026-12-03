test_that("standard scheduler fixtures reproduce real CLI contracts", {
  python <- unname(Sys.which("python3"))
  skip_if(!nzchar(python), "Python is optional unless scheduler templates are used")
  suite <- normalizePath(testthat::test_path("..", "schedulers"), mustWork = TRUE)
  withr::local_envvar(DSHPC_SCHEDULER_ADAPTER = system.file("schedulers", "dshpc_scheduler.py", package = "dsHPC"))
  result <- processx::run(python, c("-m", "unittest", "discover", "-s", suite, "-v"),
    timeout = 90, error_on_status = FALSE)
  expect_equal(result$status, 0L, info = paste(result$stdout, result$stderr))
})

test_that("scheduler helper produces external argv with existing settings only", {
  python <- unname(Sys.which("python3"))
  skip_if(!nzchar(python), "Python is optional unless scheduler templates are used")
  config <- tempfile(fileext = ".json")
  on.exit(unlink(config), add = TRUE)
  writeLines('{"schema_version":1,"scheduler":"pbs"}', config)
  values <- hpcSchedulerTemplate("pbs", config, python)
  expect_identical(values$executor_backend, "external")
  expect_identical(tail(values$external_submit_cmd, 1L), "submit")
  expect_identical(tail(values$external_status_cmd, 1L), "status")
  expect_identical(tail(values$external_cancel_cmd, 1L), "cancel")
  expect_true(all(names(values) %in% names(dsHPC:::.dshpc_config_types())))
  expect_identical(values$external_submit_cmd[[1L]], python)
  expect_error(hpcSchedulerTemplate("pbs", "relative.json"), "absolute regular file")
  expect_error(hpcSchedulerTemplate("pbs", config, "/missing/python"), "Python 3")
})

test_that("external templates preserve resource, timeout, status and cancellation contracts", {
  python <- unname(Sys.which("python3"))
  skip_if(!nzchar(python), "Python is optional unless scheduler templates are used")
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  step_dir <- file.path(home, "artifacts", "job_template", "step_001")
  dir.create(step_dir, recursive = TRUE)
  qsub <- file.path(home, "qsub")
  qstat <- file.path(home, "qstat")
  qdel <- file.path(home, "qdel")
  argv_file <- file.path(home, "submit-argv.json")
  cancelled <- file.path(home, "cancelled")
  writeLines(c(paste0("#!", python), "import json,sys,pathlib",
    paste0("pathlib.Path(", jsonlite::toJSON(argv_file, auto_unbox = TRUE),
      ").write_text(json.dumps(sys.argv[1:]))"), "print('42.server')"), qsub)
  writeLines(c("#!/bin/sh", "printf 'Job Id: 42.server\\n job_state = F\\n Exit_status = 0\\n'"), qstat)
  writeLines(c("#!/bin/sh", paste("printf '%s' \"$1\" >", shQuote(cancelled))), qdel)
  Sys.chmod(c(qsub, qstat, qdel), "0700")
  config <- file.path(home, "scheduler.json")
  writeLines(jsonlite::toJSON(list(schema_version = 1L, scheduler = "pbs",
    commands = list(qsub = qsub, qstat = qstat, qdel = qdel)), auto_unbox = TRUE), config)
  Sys.chmod(config, "0600")
  settings <- modifyList(dsHPC:::.dshpc_settings(), hpcSchedulerTemplate("pbs", config, python))
  settings$default_timeout_secs <- 300L
  settings$backend_command_timeout_secs <- 2
  prepared <- list(env_vars = character(), command = "/usr/bin/true", args = character(),
    step_dir = step_dir, output_dir = file.path(step_dir, "output"),
    script_path = file.path(step_dir, "run_step.sh"), local_step_dir = step_dir,
    runner_config = list(timeout_secs = 75L))
  id <- dsHPC:::.backend_submit_external("job_template", 1L, list(runner = NULL),
    step_dir, prepared, settings)
  expect_identical(id, "42.server")
  args <- jsonlite::fromJSON(argv_file)
  expect_true("walltime=00:01:15" %in% args)
  expect_true(any(grepl("select=1:ncpus=1:mem=", args, fixed = TRUE)))
  expect_identical(dsHPC:::.backend_status_external(id, step_dir, settings)$state, "succeeded")
  expect_true(dsHPC:::.backend_cancel_step("external", id, settings))
  expect_identical(readChar(cancelled, nchars = 9L), id)
  writeLines(c("#!/bin/sh", "exit 1"), qstat)
  Sys.chmod(qstat, "0700")
  expect_identical(dsHPC:::.backend_status_external(id, step_dir, settings)$external_state, "STATUS_UNKNOWN")
})
