hardening_prepared <- function(home) {
  job_id <- "job_mountscope"
  step_dir <- file.path(home, "artifacts", job_id, "step_001")
  for (path in file.path(step_dir, c("input", "output")))
    dir.create(path, recursive = TRUE, showWarnings = FALSE)
  list(command = "/usr/bin/true", args = character(), step_dir = step_dir,
    input_dir = file.path(step_dir, "input"), request_dir = file.path(step_dir, "input"),
    output_dir = file.path(step_dir, "output"), step = list(runner = "stage_parquet"),
    runner_config = list(timeout_secs = 30L),
    env_vars = c(PATH = "/usr/bin:/bin", HOME = file.path(step_dir, "runtime"),
      DSHPC_JOB_ID = job_id))
}

test_that("control subprocess argv, environment and output are bounded", {
  skip_on_os("windows")
  withr::local_envvar(c(DSHPC_ADMIN_KEY = "must-not-leak", TRANSPORT_SECRET = "secret"))
  output <- dsHPC:::.dshpc_system2("/usr/bin/printf", c("%s", "$(touch /tmp/not-executed); spaces"), stdout = TRUE)
  expect_identical(output, "$(touch /tmp/not-executed); spaces")
  env <- dsHPC:::.dshpc_system2("/usr/bin/env", stdout = TRUE)
  expect_false(any(grepl("SECRET|DSHPC_ADMIN|must-not-leak", env)))
  start <- proc.time()[["elapsed"]]
  out <- dsHPC:::.dshpc_system2("/bin/sleep", "3", stdout = TRUE, timeout = .1)
  expect_identical(attr(out, "status"), 124L)
  expect_lt(proc.time()[["elapsed"]] - start, 2)
  # A child which never reads stdin must not block submission before its timer.
  out <- dsHPC:::.dshpc_system2("/bin/sleep", "3", input = strrep("x", 70000L),
    stdout = TRUE, timeout = .1)
  expect_identical(attr(out, "status"), 124L)
  withr::local_options(dshpc.backend_max_output_bytes = 32L)
  out <- dsHPC:::.dshpc_system2("/usr/bin/printf", c("%s", strrep("x", 200)), stdout = TRUE)
  expect_identical(attr(out, "status"), 125L)
  expect_length(out, 0L)
})

test_that("backend timeouts retain unknown state and never confirm cancellation", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  withr::local_options(list(dshpc.home = home, dshpc.backend_command_timeout_secs = .1))
  slow <- file.path(home, "slow")
  writeLines(c("#!/bin/sh", "sleep 3", "echo SUCCEEDED"), slow)
  Sys.chmod(slow, "0700")
  settings <- dsHPC:::.dshpc_settings()
  settings$external_status_cmd <- slow
  settings$external_cancel_cmd <- slow
  settings$backend_capabilities_cmd <- slow
  settings$slurm_squeue <- slow
  settings$slurm_sacct <- slow
  expect_identical(dsHPC:::.backend_status_external("job1", home, settings)$state, "running")
  expect_identical(dsHPC:::.backend_status_slurm("123", home, settings)$external_state, "UNKNOWN")
  expect_false(dsHPC:::.backend_cancel_step("external", "job1", settings))
  expect_false(dsHPC:::.backend_external_capabilities(settings)$available)
})

test_that("container mounts expose only admitted inputs and own output", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  withr::local_options(dshpc.home = home)
  prepared <- hardening_prepared(home)
  settings <- dsHPC:::.dshpc_settings()
  settings$container_run_as_current_user <- FALSE
  mounts <- dsHPC:::.backend_job_mounts(prepared, settings)
  expect_equal(mounts$source, c(prepared$input_dir, prepared$output_dir))
  expect_equal(mounts$read_only, c(TRUE, FALSE))
  for (runtime in c("docker", "podman", "apptainer", "singularity")) {
    command <- if (runtime %in% c("docker", "podman")) dsHPC:::.backend_docker_like_command(
      list(name = runtime, command = paste0("/usr/bin/", runtime)),
      list(image = "approved@sha256:digest", pull = "never"), prepared, settings) else
      dsHPC:::.backend_apptainer_command(list(name = runtime, command = paste0("/usr/bin/", runtime)),
        list(image = "approved.sif"), prepared, settings)
    expect_match(command, paste0(prepared$input_dir, ":", prepared$input_dir, ":ro"), fixed = TRUE)
    expect_match(command, paste0(prepared$output_dir, ":", prepared$output_dir, ":rw"), fixed = TRUE)
    expect_match(command, "'--network' 'none'", fixed = TRUE)
    expect_false(grepl(paste0(home, ":", home), command, fixed = TRUE))
  }
  prepared$input_dir <- home
  prepared$request_dir <- NULL
  expect_error(dsHPC:::.backend_job_mounts(prepared, settings), "job boundary")
  prepared <- hardening_prepared(home)
  malicious <- settings
  malicious$backend_path_mappings <- list(list(local = prepared$input_dir, backend = "/"))
  expect_error(dsHPC:::.backend_job_mounts(prepared, malicious), "mount boundary")
  malicious$backend_path_mappings <- list(list(local = home, backend = "/compute/../host"))
  expect_error(dsHPC:::.backend_job_mounts(prepared, malicious), "mount boundary")
  expect_error(dsHPC:::.backend_docker_like_command(list(name = "docker", command = "docker"),
    list(image = "x", pull = "never", extra_args = c("--volume", "/:/host")), prepared, settings),
    "extra_args are disabled")
})

test_that("Kubernetes has job subpaths, restricted identity and deny-all policy", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  withr::local_options(dshpc.home = home)
  prepared <- hardening_prepared(home)
  settings <- dsHPC:::.dshpc_settings()
  settings$kubernetes_pvc <- "approved-artifacts"
  contract <- dsHPC:::.backend_kubernetes_contract(settings)
  manifest <- dsHPC:::.backend_kubernetes_job_manifest("test-job", "job_mountscope", 1L,
    prepared$step, prepared, "approved@sha256:digest", contract, settings)
  pod <- manifest$spec$template$spec
  expect_false(pod$automountServiceAccountToken)
  expect_true(pod$securityContext$runAsNonRoot)
  expect_identical(pod$securityContext$seccompProfile$type, "RuntimeDefault")
  runner <- pod$containers[[1L]]
  expect_false(runner$securityContext$allowPrivilegeEscalation)
  expect_true(runner$securityContext$readOnlyRootFilesystem)
  expect_equal(runner$securityContext$capabilities$drop, list("ALL"))
  mounts <- runner$volumeMounts
  expect_identical(mounts[[1L]]$subPath, "artifacts/job_mountscope/step_001/input")
  expect_true(mounts[[1L]]$readOnly)
  expect_identical(mounts[[2L]]$subPath, "artifacts/job_mountscope/step_001/output")
  expect_false(mounts[[2L]]$readOnly)
  expect_true(manifest$spec$activeDeadlineSeconds > 0)
  policy <- dsHPC:::.backend_kubernetes_network_policy("test-job", "job_mountscope", 1L)
  expect_equal(policy$spec$podSelector$matchLabels, manifest$spec$template$metadata$labels)
  expect_length(policy$spec$ingress, 0L)
  expect_length(policy$spec$egress, 0L)
  expect_equal(policy$spec$policyTypes, list("Ingress", "Egress"))
})

test_that("runner parameters and ambient secrets stay out of env and logs", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  withr::local_options(list(dshpc.home = home, dshpc.max_retries = 0L))
  withr::local_envvar(DSHPC_ADMIN_KEY = "ambient-private-key")
  script <- file.path(home, "approved_runner.py")
  writeLines(c("import json,sys,pathlib", "request=json.load(open(sys.argv[1]))",
    "print(request['params']['value'])", "print(request['params']['value'],file=sys.stderr)",
    "pathlib.Path(sys.argv[2], 'metrics.json').write_text('{}')"), script)
  cfg <- ds_runner("private_params", "/usr/bin/python3",
    args = c(script, "{request_file}", "{output_dir}"),
    params = list(value = ds_param("string")),
    outputs = list(metrics = ds_output("metrics.json", kind = "json")))
  trusted_hpc_call(register_dshpc_runner, cfg)
  step <- list(type = "run", plane = "artifact", runner = "private_params",
    config = list(value = "patient-value-must-not-log"))
  spec <- list(steps = list(step), label = "dsHPC_test")
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  dsHPC:::.store_create_job(db, "job_private_params", "owner", spec, 1L)
  dsHPC:::.store_update_job(db, "job_private_params", state = "RUNNING", step_index = 1L)
  step_dir <- dsHPC:::.ensure_step_dir("job_private_params", 1L)
  prepared <- dsHPC:::.prepare_artifact_command(db, "job_private_params", 1L, step, step_dir, NULL)
  expect_false(any(grepl("patient-value|ambient-private|DSHPC_CFG", prepared$env_vars)))
  expect_false(any(grepl("patient-value", prepared$args)))
  request <- jsonlite::fromJSON(prepared$request_file)
  expect_identical(request$params$value, step$config$value)
  dsHPC:::.launch_artifact_process(prepared, step_dir, db, "job_private_params", 1L)
  deadline <- Sys.time() + 3
  while (!file.exists(file.path(step_dir, "exit_code")) && Sys.time() < deadline) Sys.sleep(.02)
  expect_identical(dsHPC:::.read_exit_code(step_dir), 0L)
  logs <- list.files(step_dir, pattern = "[.]log$", full.names = TRUE)
  content <- paste(unlist(lapply(logs, readLines, warn = FALSE)), collapse = "\n")
  expect_false(grepl("patient-value|ambient-private", content))
  dsHPC:::.worker_finalize_artifact_step(db, "job_private_params", 1L, "private_params", 0L)
  row <- DBI::dbGetQuery(db, "SELECT name, path_or_ref FROM outputs WHERE job_id='job_private_params'")
  expect_true("metrics" %in% row$name)
  expect_true(any(endsWith(row$path_or_ref, "metrics.json")))
})

test_that("request input descriptors use backend paths before receipt sealing", {
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  withr::local_options(list(dshpc.home = home, dshpc.executor_backend = "external",
    dshpc.backend_path_mappings = list(list(local = home, backend = "/compute/jobs"))))
  source <- file.path(home, "private-patient-name.csv")
  writeLines("synthetic", source)
  cfg <- ds_runner("mapped_request", "/usr/bin/true", args = "{request_file}",
    params = list(label = ds_param("string")), inputs = list(data = ds_input()))
  trusted_hpc_call(register_dshpc_runner, cfg)
  step <- list(type = "run", plane = "artifact", runner = "mapped_request",
    config = list(label = source), artifacts = list(data = ds_input_file(source)))
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  dsHPC:::.store_create_job(db, "job_mapped_request", "owner",
    list(steps = list(step)), 1L)
  step_dir <- dsHPC:::.ensure_step_dir("job_mapped_request", 1L)
  prepared <- dsHPC:::.prepare_artifact_command(db, "job_mapped_request", 1L,
    step, step_dir, NULL)
  request <- jsonlite::fromJSON(prepared$request_file)
  expect_true(startsWith(request$inputs$data$path, "/compute/jobs/artifacts/job_mapped_request/"))
  expect_false(grepl("private-patient-name", request$inputs$data$path, fixed = TRUE))
  expect_identical(request$params$label, source)
  expect_identical(request$inputs$data$sha256, digest::digest(file = source, algo = "sha256"))
})
