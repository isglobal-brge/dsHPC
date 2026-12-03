test_that("the SDK is exported without exposing submission as a DS method", {
  expect_true(all(c("ds_runner", "ds_job", "ds_submit", "ds_test_runner",
    "ds_input", "ds_output", "ds_publication", "ds_pipeline") %in%
      getNamespaceExports("dsHPC")))
  expect_false("ds_submit" %in% .description_method_table("AssignMethods")$name)
  expect_error(ds_submit(list()), "trusted server packages")
})

test_that("typed runner parameters enforce types, limits and finite scalar values", {
  cfg <- ds_runner("typed", "python", args = c("static.py", "{request_file}"),
    params = list(threshold = ds_param("number", min = 0, max = 1),
      mode = ds_param("string", enum = c("fast", "full")),
      count = ds_param("integer"), enabled = ds_param("boolean")))
  good <- list(threshold = 0.5, mode = "fast", count = 2L, enabled = TRUE)
  check <- function(params) dsHPC:::.validate_runner_params(
    list(runner = "typed", config = params), cfg, 1L)
  expect_silent(check(good))
  for (value in list(NA_real_, Inf, NaN, "0.5", c(0.1, 0.2), list(0.1),
                     structure(0.5, class = "custom"))) {
    bad <- good; bad$threshold <- value
    expect_error(check(bad), "parameter|Parameter")
  }
  for (value in list(-1, 2)) {
    bad <- good; bad$threshold <- value
    expect_error(check(bad), "outside")
  }
  bad <- good; bad$count <- 0.5
  expect_error(check(bad), "Invalid type")
  bad <- good; bad$mode <- "$(touch marker)"
  expect_error(check(bad), "outside")
  bad <- good; bad$extra <- TRUE
  expect_error(check(bad), "does not allow")
  expect_error(check(good[-1]), "Required")
  expect_error(ds_param("number", min = 2, max = 1), "exceeds")
  expect_error(ds_param("string", max_length = Inf), "finite")
})

test_that("shell and interpreter text declarations are rejected before execution", {
  for (command in c("/bin/sh", "bash", "cmd.exe", "powershell", "busybox")) {
    expect_error(ds_runner("unsafe", command, c("script", "{request_file}")), "Shell")
  }
  for (spec in list(c("python", "-c"), c("python3", "-cprint(1)"),
                   c("Rscript", "-e"), c("node", "--eval"), c("perl", "-e"))) {
    expect_error(ds_runner("unsafe", spec[[1]], c(spec[[2]], "{request_file}")),
      "Interpreter text")
  }
  expect_error(ds_runner("unsafe", "/usr/bin/env",
    c("sh", "{request_file}")), "command-wrapper")
  expect_error(ds_runner("unsafe", "python", c("x.py", "{request_file}", "{value}"),
    params = list(value = ds_param())), "placeholder")
  expect_error(ds_runner("unsafe", "python", c("x.py", "{request_file}"),
    env = list(API_TOKEN = "private-marker")), "non-allowlisted")
  expect_error(ds_runner("unsafe", "python", c("x.py", "{request_file}"),
    env = list(DSHPC_CFG_PASSWORD = "private-marker")), "reserved")
  for (container in list(list(command = "/bin/sh", args_template = c("-c", "payload")),
                         list(command = "python", args_template = c("-c", "payload")))) {
    expect_error(dsHPC:::.validate_runner_config(list(name = "unsafe_container",
      command = "/bin/true", args_template = character(), container = container)),
      "Shell|Interpreter text")
  }
  expect_silent(ds_runner("safe", "python3", c("x.py", "{request_file}"),
    env = list(OMP_NUM_THREADS = 1L)))
})

test_that("fake execution verifies contracts and treats injection strings as data", {
  marker <- tempfile("injection-marker-")
  payload <- paste0("$(touch ", marker, "); 'quoted'")
  cfg <- ds_runner("fake", "python", c("fake.py", "{request_file}"),
    params = list(text = ds_param()),
    outputs = list(result = ds_output("result.json", kind = "json", schema = "result_v1")))
  out <- ds_test_runner(cfg, list(text = payload), execute = function(request, output_dir) {
    expect_identical(request$params$text, payload)
    jsonlite::write_json(list(ok = TRUE), file.path(output_dir, "result.json"), auto_unbox = TRUE)
  })
  expect_false(file.exists(marker))
  expect_match(out$result$sha256, "^[a-f0-9]{64}$")
  expect_null(out$result$path)
  expect_error(ds_test_runner(cfg, list(text = "ok"), execute = function(...) NULL), "missing")
  expect_error(ds_test_runner(cfg, list(text = "ok"), execute = function(request, output_dir) {
    writeLines("invalid JSON", file.path(output_dir, "result.json"))
  }), "JSON output")
})

test_that("input staging checks hashes, kinds and pseudonymous names", {
  file <- tempfile("patient-sensitive-name-", fileext = ".csv")
  on.exit(unlink(file), add = TRUE)
  writeLines("x\n1", file)
  artifact <- ds_input_file(file, "table")
  cfg <- ds_runner("fake", "python", c("fake.py", "{request_file}"),
    inputs = list(data = ds_input("table")))
  expect_silent(ds_test_runner(cfg, artifacts = list(data = artifact),
    execute = function(request, output_dir) {
      expect_false(grepl("patient-sensitive-name", request$inputs$data$path, fixed = TRUE))
      expect_match(basename(request$inputs$data$path), "^input_[a-f0-9]+\\.csv$")
      expect_identical(digest::digest(file = request$inputs$data$path, algo = "sha256"), artifact$sha256)
    }))
  expect_error(ds_test_runner(cfg, execute = function(...) NULL), "missing")
  wrong <- artifact; wrong$kind <- "image"
  expect_error(ds_test_runner(cfg, artifacts = list(data = wrong), execute = function(...) NULL), "contract")
  expect_error(ds_test_runner(cfg, artifacts = list(extra = artifact), execute = function(...) NULL), "Undeclared")
  writeLines("tampered", file)
  expect_error(ds_test_runner(cfg, artifacts = list(data = artifact), execute = function(...) NULL), "checksum")
})

test_that("input staging budgets all copies before hashing or allocating them", {
  fixture <- withr::local_tempdir()
  staging <- file.path(fixture, "input")
  dir.create(staging)
  sources <- file.path(fixture, c("a.csv", "b.csv"))
  for (source in sources) writeBin(charToRaw("123456"), source)
  artifacts <- stats::setNames(lapply(sources, ds_input_file, kind = "table"),
    c("first", "second"))
  cfg <- ds_runner("budgeted", "python", c("fake.py", "{request_file}"),
    inputs = list(first = ds_input("table", required = FALSE),
      second = ds_input("table", required = FALSE)))
  prepare <- function(values = artifacts) dsHPC:::.dshpc_prepare_runner_request(
    list(config = list(), artifacts = values), cfg, staging)
  withr::local_options(list(dshpc.max_input_bytes = 10,
    dshpc.max_artifact_files = 100L))
  testthat::local_mocked_bindings(digest = function(...) {
    stop("Input was hashed before budget preflight.")
  }, .package = "digest")

  # Each source fits alone, but their copies together exceed the byte quota.
  expect_error(prepare(), "input byte quota")
  expect_length(list.files(staging, all.files = TRUE, no.. = TRUE), 0L)
  # Reusing a source in two ports still requires two distinct staged copies.
  expect_error(prepare(list(first = artifacts$first, second = artifacts$first)),
    "input byte quota")
  expect_length(list.files(staging, pattern = "^input_"), 0L)

  writeBin(charToRaw("12345"), file.path(staging, "already.csv"))
  expect_error(prepare(artifacts["first"]), "input byte quota")
  expect_identical(list.files(staging), "already.csv")

  withr::local_options(list(dshpc.max_input_bytes = 100,
    dshpc.max_artifact_files = 2L))
  # The root directory, its existing file and the proposed new copy count.
  expect_error(prepare(artifacts["first"]), "file-count quota")
  expect_identical(list.files(staging), "already.csv")
})

test_that("file and output contracts reject traversal and symbolic links", {
  for (file in c("../outside", "/etc/passwd", "x/../../outside", "a\\..\\b"))
    expect_error(ds_output(file), "relative paths")
  skip_on_os("windows")
  source <- tempfile(); link <- tempfile()
  on.exit(unlink(c(source, link)), add = TRUE)
  writeLines("private", source)
  skip_if_not(file.symlink(source, link))
  expect_error(ds_input_file(link), "symbolic links")
  cfg <- ds_runner("fake", "python", c("fake.py", "{request_file}"),
    outputs = list(result = ds_output("result.txt")))
  expect_error(ds_test_runner(cfg, execute = function(request, output_dir) {
    file.symlink(source, file.path(output_dir, "result.txt"))
  }), "symbolic links")
})

test_that("file input descriptors reject multiple hardlinks", {
  source <- tempfile(); link <- tempfile()
  on.exit(unlink(c(source, link)), add = TRUE)
  writeLines("private", source)
  skip_if_not(file.link(source, link))
  expect_error(ds_input_file(source), "one link")
  expect_error(ds_input_file(link), "one link")
})

test_that("pipeline builders reject cycles and unknown declared ports immediately", {
  step <- ds_step_emit("result", 1L)
  expect_error(ds_pipeline(list(ds_pipeline_node("a", step, "b"),
    ds_pipeline_node("b", step, "a"))), "cycle")
  expect_error(ds_pipeline(list(ds_pipeline_node("a", step, "absent"))), "unknown node")
  expect_error(ds_pipeline(list(ds_pipeline_node("a", step),
    ds_pipeline_node("b", step, list(ds_output_ref("a", "absent"))))), "output port")
  expect_s3_class(ds_pipeline(list(ds_pipeline_node("a", step),
    ds_pipeline_node("b", step, list(ds_output_ref("a", "result"))))), "dshpc_pipeline")
  expect_error(ds_job(list(step), command = "arbitrary"), "Unknown job")
})

test_that("unsupported session kinds and named unavailable publishers fail closed", {
  for (type in c("assign_table", "assign_resource", "assign_expr", "aggregate")) {
    expect_error(dsHPC:::.validate_job_spec(list(label = "dsHPC", steps = list(
      list(type = type, plane = "session")))), "Unsupported session")
  }
  expect_error(dsHPC:::.validate_job_spec(list(label = "dsHPC", steps = list(
    list(type = "publish_asset", publish_kind = "missingPublisher")))), "publisher is unavailable")
  expect_error(trusted_hpc_call(register_dshpc_publisher, "typedPublisher",
    function(...) NULL, interface = "v2"), "requires a domain validator")
  expect_error(ds_publication("/tmp/private"), "opaque")
  expect_identical(ds_publication("asset_abc")$classification, "server_reusable")
})

test_that("v2 publication validates before committing and is idempotent on a root", {
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home, dshpc.worker_autostart = FALSE))
  on.exit(cleanup_test_home(home), add = TRUE)
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  spec <- make_test_spec()
  root <- trusted_hpc_call(hpcTrackingCreateInternal)
  job <- trusted_hpc_call(hpcSubmitInternal, spec, tracking_id = root$tracking_id)
  dir <- file.path(home, "artifacts", job$job_id, "step_001", "output")
  dir.create(dir, recursive = TRUE, showWarnings = FALSE)
  writeLines('{"ok":true}', file.path(dir, "metrics.json"))
  step <- ds_step_publish("typedPublisher", list(metrics = ds_output("metrics.json", "json")))
  step$step_index <- 2L
  calls <- 0L
  keys <- character()
  entry <- list(owner = "dsHPC", validator = function(context, outputs) FALSE,
    fn = function(context, outputs) {
      calls <<- calls + 1L
      keys <<- c(keys, context$publication_key)
      expect_null(context$db)
      ds_publication("asset_abc")
    })
  expect_error(dsHPC:::.publish_v2(job$job_id, step, dir, db, entry), "validation failed")
  expect_identical(calls, 0L)
  entry$validator <- function(context, outputs) identical(outputs$metrics$kind, "json")
  expect_identical(dsHPC:::.publish_v2(job$job_id, step, dir, db, entry)$reference, "asset_abc")
  expect_identical(dsHPC:::.publish_v2(job$job_id, step, dir, db, entry)$reference, "asset_abc")
  expect_identical(keys[[1]], keys[[2]])
  expect_equal(DBI::dbGetQuery(db, "SELECT count(*) n FROM tracking_outputs")$n, 1)
})

test_that("a named DAG port stages only its declared file when filename differs", {
  python <- unname(Sys.which("python3"))
  skip_if(!nzchar(python), "Python is required for the subprocess contract fixture")
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home, dshpc.worker_autostart = FALSE,
    dshpc.executor_backend = "embedded", dshpc.step_cache = FALSE))
  on.exit(cleanup_test_home(home), add = TRUE)
  producer <- file.path(home, "producer.py")
  consumer <- file.path(home, "consumer.py")
  writeLines(c("import json,sys,pathlib", "r=json.loads(pathlib.Path(sys.argv[1]).read_text())",
    "out=pathlib.Path(sys.argv[2])", "(out/'different.json').write_text(json.dumps({'ok':True}))",
    "(out/'unselected.txt').write_text('private synthetic fixture')"), producer)
  writeLines(c("import json,sys,pathlib", "r=json.loads(pathlib.Path(sys.argv[1]).read_text())",
    "selected=pathlib.Path(r['inputs']['selected']['path'])",
    "assert selected.name == 'selected'", "assert not (selected.parent/'unselected.txt').exists()",
    "pathlib.Path(sys.argv[2],'received.json').write_text(selected.read_text())"), consumer)
  cfg1 <- ds_runner("sdk_producer", python, c(producer, "{request_file}", "{output_dir}"),
    outputs = list(metrics = ds_output("different.json", "json"),
      other = ds_output("unselected.txt")))
  cfg2 <- ds_runner("sdk_consumer", python, c(consumer, "{request_file}", "{output_dir}"),
    inputs = list(selected = ds_input("json")),
    outputs = list(received = ds_output("received.json", "json")))
  trusted_hpc_call(register_dshpc_runner, cfg1)
  trusted_hpc_call(register_dshpc_runner, cfg2)
  job <- ds_job(label = "dsHPC", pipeline = ds_pipeline(list(
    ds_pipeline_node("producer", ds_step_run_artifact("sdk_producer")),
    ds_pipeline_node("consumer", ds_step_run_artifact("sdk_consumer"),
      inputs = list(selected = ds_output_ref("producer", "metrics"))))))
  handle <- trusted_hpc_call(ds_submit, job)
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  for (index in 1:2) {
    dsHPC:::.worker_dispatch(db)
    proc <- dsHPC:::.proc_registry[[paste0(handle$job_id, "_", index)]]
    expect_false(is.null(proc))
    if (is.null(proc)) stop("SDK integration runner did not dispatch: ",
      paste(dsHPC:::.dag_steps(db, handle$job_id)$state, collapse = ";"), " errors=",
      paste(dsHPC:::.dag_steps(db, handle$job_id)$error_message, collapse = ";"))
    proc$wait(10000)
    expect_false(proc$is_alive())
    dsHPC:::.dshpc_settings_for_spec(dsHPC:::.store_get_spec(db, handle$job_id))
    dsHPC:::.worker_reap(db)
  }
  expect_identical(dsHPC:::.store_get_job(db, handle$job_id)$state, "FINISHED")
  outputs <- DBI::dbGetQuery(db, "SELECT name, content_sha256 FROM outputs WHERE job_id = ?",
    params = list(handle$job_id))
  expect_true(all(c("metrics", "received") %in% outputs$name))
  expect_true(all(grepl("^[a-f0-9]{64}$", outputs$content_sha256)))
  manifest <- jsonlite::read_json(file.path(home, "artifacts", handle$job_id,
    "step_002", "input", "inputs.json"))
  expect_identical(manifest$selected$output, "metrics")
})

test_that("delegation minimisation declarations survive typed request staging", {
  file <- tempfile(fileext = ".csv")
  on.exit(unlink(file), add = TRUE)
  writeLines("x\n1", file)
  cfg <- ds_runner("minimised", "python", c("fake.py", "{request_file}"),
    inputs = list(data = ds_input("table")))
  artifact <- ds_input_file(file, "table")
  artifact$minimisation <- list(applied = TRUE, crop = list(origin = c(0, 0), size = c(4, 4)))
  expect_silent(ds_test_runner(cfg, artifacts = list(data = artifact),
    execute = function(request, output_dir) {
      expect_true(request$inputs$data$minimisation$applied)
    }))
  artifact$minimisation$applied <- FALSE
  expect_error(ds_test_runner(cfg, artifacts = list(data = artifact), execute = function(...) NULL),
    "Invalid crop")
})
