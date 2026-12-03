.pipeline_test_bundle <- function() {
  directory <- withr::local_tempdir(.local_envir = parent.frame())
  writeLines("workflow { }", file.path(directory, "main.nf"))
  ds_pipeline_bundle(directory, "main.nf")
}

.pipeline_test_config <- function(bundle = .pipeline_test_bundle()) {
  ds_pipeline_runner("test_pipeline", "nextflow", version = "24.10.4",
    image = paste0("example/pinned@sha256:", strrep("a", 64)), bundle = bundle,
    entrypoint = "main.nf", executable = "/opt/nextflow/nextflow",
    inputs = list(table = ds_input("table")),
    outputs = list(metrics = ds_output("metrics.json", "json")))
}

test_that("pipeline kinds require immutable identities and fixed argv contracts", {
  cfg <- .pipeline_test_config()
  expect_identical(cfg$pipeline$network, "none")
  expect_identical(cfg$container$pull, "never")
  expect_identical(cfg$protocol, "request_v1")
  expect_match(cfg$pipeline$bundle$sha256, "^[a-f0-9]{64}$")
  validate <- dsHPC:::.validate_runner_config
  bad <- cfg; bad$pipeline$version <- "latest"
  expect_error(validate(bad), "exact version")
  bad <- cfg; bad$container$image <- "example:latest"
  expect_error(validate(bad), "digest-pinned")
  bad <- cfg; bad$pipeline$bundle$sha256 <- strrep("0", 64)
  expect_error(validate(bad), "manifest checksum")
  bad <- cfg; bad$pipeline$entrypoint <- "../outside"
  expect_error(validate(bad), "relative paths")
  bad <- cfg; bad$pipeline$entrypoint <- "other.nf"
  expect_error(validate(bad), "not in the pinned bundle")
  bad <- cfg; bad$args_template <- c("unapproved.py", "{request_file}")
  expect_error(validate(bad), "static request_v1")
  bad <- cfg; bad$container_command <- "/usr/bin/true"
  expect_error(validate(bad), "static request_v1")
  bad <- cfg; bad$pipeline$executable <- "/bin/bash"
  expect_error(validate(bad), "Shell")
  bad <- cfg; bad$pipeline$kind <- "monai"; bad$pipeline$map_args <- c("-c", "payload")
  bad$pipeline$executable <- "/usr/bin/python3"
  expect_error(validate(bad), "Interpreter text")
  path <- tempfile(fileext = ".yml")
  on.exit(unlink(path), add = TRUE)
  yaml::write_yaml(cfg, path)
  expect_equal(validate(yaml::read_yaml(path)), cfg)
  expect_error(register_dshpc_runner(cfg), "trusted server packages")
})

test_that("pinned bundles are verified before staging and cannot follow links", {
  bundle <- .pipeline_test_bundle()
  cfg <- .pipeline_test_config(bundle)
  input <- withr::local_tempdir()
  root <- dsHPC:::.dshpc_stage_pipeline_bundle(cfg, input)
  staged <- file.path(root, "bundle", "main.nf")
  expect_identical(digest::digest(file = staged, algo = "sha256"), bundle$files[[1]]$sha256)
  manifest <- jsonlite::read_json(file.path(root, "manifest.json"))
  expect_null(manifest$bundle$directory)
  expect_identical(manifest$bundle$sha256, bundle$sha256)
  expect_identical(dsHPC:::.dshpc_stage_pipeline_bundle(cfg, input), root)
  unlink(staged)
  expect_identical(dsHPC:::.dshpc_stage_pipeline_bundle(cfg, input), root)
  expect_identical(digest::digest(file = staged, algo = "sha256"), bundle$files[[1]]$sha256)
  writeLines("changed", file.path(bundle$directory, "main.nf"))
  empty <- withr::local_tempdir()
  expect_error(dsHPC:::.dshpc_stage_pipeline_bundle(cfg, empty), "checksum")
  expect_length(list.files(empty, all.files = TRUE, no.. = TRUE), 0L)
  link <- file.path(bundle$directory, "linked.nf")
  skip_if_not(file.symlink(file.path(bundle$directory, "main.nf"), link))
  expect_error(ds_pipeline_bundle(bundle$directory, "linked.nf"), "symbolic links")
})

test_that("pipeline network defaults require a real isolation backend", {
  cfg <- .pipeline_test_config()
  settings <- dsHPC:::.dshpc_settings()
  settings$executor_backend <- "embedded"
  settings$container_runtime <- "none"
  expect_error(dsHPC:::.dshpc_pipeline_assert_backend(cfg, settings), "isolating container")
  settings$container_network <- "host"
  expect_error(dsHPC:::.dshpc_pipeline_assert_backend(cfg, settings), "container_network")
  settings$executor_backend <- "kubernetes"
  settings$container_network <- "none"
  settings$kubernetes_network_policy_enforced <- FALSE
  expect_error(dsHPC:::.dshpc_pipeline_assert_backend(cfg, settings), "network isolation")
  settings$kubernetes_network_policy_enforced <- TRUE
  expect_silent(dsHPC:::.dshpc_pipeline_assert_backend(cfg, settings))
  expect_silent(dsHPC:::.dshpc_pipeline_assert_backend(list(), settings))
})

test_that("pipeline Python adapters exercise synthetic CLI and MAP manifests", {
  python <- unname(Sys.which("python3"))
  skip_if(!nzchar(python), "Python is required for optional pipeline fixtures")
  result <- processx::run(python, c("-B", test_path("..", "pipelines", "test_pipeline_adapter.py")),
    timeout = 20, error_on_status = FALSE,
    env = c(DSHPC_TEST_RESOURCES = system.file(package = "dsHPC")))
  expect_equal(result$status, 0L, info = result$stderr)
})

test_that("an analyst submits and observes all three fixed examples through DSI", {
  skip_if_not_installed("DSLite")
  skip_if_not_installed("dsHPCClient")
  python <- unname(Sys.which("python3"))
  skip_if(!nzchar(python), "Python is required for optional pipeline fixtures")
  package_root <- system.file(package = "dsHPC")
  home <- setup_test_home()
  on.exit(cleanup_test_home(home), add = TRUE)
  example <- system.file("examples", "pipelines", package = "dsHPC")
  lib <- withr::local_tempdir()
  withr::local_libpaths(c(lib, .libPaths()))
  for (package in c("dsPipelineExamples", "dsPipelineExamplesClient")) {
    result <- processx::run(file.path(R.home("bin"), "R"), c("CMD", "INSTALL", "--no-docs",
      "--no-help", "--no-html", "--no-test-load", paste0("--library=", lib),
      file.path(example, package)), timeout = 60, error_on_status = FALSE,
      env = c(R_LIBS = paste(.libPaths(), collapse = .Platform$path.sep)))
    expect_equal(result$status, 0L, info = result$stderr)
  }
  loadNamespace("dsPipelineExamples")
  loadNamespace("dsPipelineExamplesClient")
  on.exit({
    unloadNamespace("dsPipelineExamplesClient")
    unloadNamespace("dsPipelineExamples")
  }, add = TRUE)
  bin <- file.path(home, "bin")
  dir.create(bin)
  for (name in c("nextflow", "snakemake", "docker")) {
    source <- test_path("..", "pipelines", if (name == "docker") "fake_container.py" else "fake_engine.py")
    file.copy(source, file.path(bin, name))
    Sys.chmod(file.path(bin, name), "0700")
  }
  withr::local_envvar(PATH = paste(bin, Sys.getenv("PATH"), sep = .Platform$path.sep))
  withr::local_options(list(dshpc.home = home, dshpc.worker_autostart = FALSE,
    dshpc.executor_backend = "embedded", dshpc.container_runtime = "docker",
    dshpc.container_network = "none", dshpc.container_run_as_current_user = FALSE,
    dshpc.step_cache = FALSE))
  kinds <- c("nextflow", "snakemake", "monai")
  bundles <- stats::setNames(vapply(kinds, function(kind) system.file("workflows", kind,
    package = "dsPipelineExamples"), character(1)), kinds)
  map <- file.path(home, "map-fixture")
  dir.create(map)
  file.copy(list.files(bundles[["monai"]], full.names = TRUE), map)
  app <- file.path(map, "app.py")
  manifest <- jsonlite::read_json(file.path(map, "app.json"))
  manifest$command <- paste(python, app)
  jsonlite::write_json(manifest, file.path(map, "app.json"), auto_unbox = TRUE)
  bundles[["monai"]] <- map
  dsPipelineExamples::prepare_pipeline_examples(
    images = stats::setNames(rep(paste0("synthetic/pipeline@sha256:", strrep("a", 64)), 3), kinds),
    executables = c(nextflow = file.path(bin, "nextflow"),
      snakemake = file.path(bin, "snakemake"), monai = python),
    python = python, bundles = bundles, map_args = app)

  config <- .dshpc_dslite_config()
  config$AggregateMethods <- rbind(config$AggregateMethods,
    data.frame(name = "pipelineExampleDS", value = "dsPipelineExamples::pipelineExampleDS",
      package = "dsPipelineExamples", version = "0.1.0", type = "aggregate",
      class = "function", stringsAsFactors = FALSE))
  server <- DSLite::newDSLiteServer(config = config, strict = TRUE)
  environment <- environment()
  assign("pipeline_examples_server", server, envir = environment)
  withr::local_options(datashield.env = environment)
  connection <- DSI::dsConnect(DSLite::DSLite(), name = "site", url = "pipeline_examples_server")
  on.exit(DSI::dsDisconnect(connection), add = TRUE)
  options_file <- file.path(home, "worker-options.rds")
  selected <- options()[grepl("^(dshpc\\.|default\\.dshpc\\.|nfilter\\.)", names(options()))]
  saveRDS(selected, options_file)
  stop_file <- file.path(home, "stop-worker")
  worker <- processx::process$new(file.path(R.home("bin"), "Rscript"),
    c(test_path("..", "pipelines", "fixture_worker.R"), package_root, options_file, stop_file),
    stdout = "|", stderr = "|", cleanup_tree = TRUE,
    env = c(R_LIBS = paste(.libPaths(), collapse = .Platform$path.sep),
      PATH = Sys.getenv("PATH")))
  on.exit({
    if (dir.exists(home)) writeLines("stop", stop_file)
    worker$wait(2000)
    if (worker$is_alive()) worker$kill_tree()
  }, add = TRUE, after = FALSE)

  # This is the actual analyst-facing script: exported clients over DSI only.
  analyst <- new.env(parent = globalenv())
  analyst$conns <- list(site = connection)
  source(file.path(example, "analyst-acceptance.R"), local = analyst, echo = FALSE)
  expect_named(analyst$pipeline_jobs, kinds)
  for (observation in analyst$pipeline_jobs) {
    expect_match(unname(observation$ids), "^trk_")
    text <- jsonlite::toJSON(observation, auto_unbox = TRUE)
    expect_false(grepl(home, text, fixed = TRUE))
    expect_false(grepl("metrics.json|sha256|synthetic/pipeline|\"total\"", text))
  }
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  jobs <- DBI::dbGetQuery(db, "SELECT state, error_message FROM jobs")
  states <- jobs$state
  diagnostics <- unlist(lapply(list.files(home, pattern = "stub-error", recursive = TRUE,
    full.names = TRUE), readLines), use.names = FALSE)
  expect_length(states, 3L)
  expect_true(all(states == "FINISHED"), info = paste(c(states, jobs$error_message,
    worker$read_error(), diagnostics), collapse = ", "))
  output_files <- DBI::dbGetQuery(db, "SELECT path_or_ref FROM outputs WHERE name = 'metrics'")$path_or_ref
  expect_length(output_files, 3L)
  for (path in output_files)
    expect_equal(jsonlite::read_json(path), list(rows = 3L, total = 12))
  expect_false("ds_pipeline_runner" %in% config$AggregateMethods$name)
})
