test_that("provenance is server-only and leaves ordinary execution optional", {
  expect_error(dsHPC::ds_export_provenance("job", "unused", "dsHPC", NULL),
    "trusted server packages")
  expect_false("ds_export_provenance" %in% .description_method_table("AggregateMethods")$name)
  expect_false("ds_export_provenance" %in% .description_method_table("AssignMethods")$name)
})

test_that("provenance snapshots use verified byte digests and exclude private metadata", {
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home))
  on.exit(cleanup_test_home(home), add = TRUE)
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  spec <- make_test_spec()
  spec$steps[[1]]$config <- list(threshold = 0.5, password = "secret-marker")
  spec$.dshpc_provider <- "dsHPC"
  spec$.dshpc_runtime_revision <- getOption("dshpc.runtime_revision")
  spec$.dshpc_runtime_identity <- dsHPC:::.dshpc_runtime_identity(spec, "dsHPC")
  dsHPC:::.store_create_job(db, "job_provenance", "private-owner", spec, 1L)
  root <- file.path(home, "artifacts", "job_provenance", "step_001", "output")
  dir.create(root, recursive = TRUE)
  file <- file.path(root, "patient-name.txt")
  writeLines("synthetic result", file)
  dsHPC:::.db_register_output(db, "job_provenance", 1L, "patient-alias", "file", file)
  dsHPC:::.store_update_step(db, "job_provenance", 1L, state = "done",
    output_ref = "artifacts/job_provenance/step_001/output")
  dsHPC:::.store_update_job(db, "job_provenance", state = "FINISHED",
    started_at = "2026-12-03T00:00:00Z", finished_at = "2026-12-03T00:00:01Z")
  snapshot <- function(params = list(), publication = NULL, label = "dsHPC_test")
    dsHPC:::.dshpc_provenance_snapshot(db, "job_provenance", label, params, publication)
  s <- snapshot()
  text <- as.character(jsonlite::toJSON(s, auto_unbox = TRUE))
  expect_false(grepl("secret-marker|password|private-owner|patient-name|patient-alias|threshold", text))
  expect_identical(s$outputs[[1]]$sha256, digest::digest(file = file, algo = "sha256"))
  expect_identical(snapshot(list(`1` = "threshold"))$parameters$step_1$threshold, 0.5)
  expect_error(snapshot(list(`1` = "password")), "Sensitive")
  expect_error(snapshot(list(`2` = "threshold")), "existing step")
  expect_error(snapshot(publication = 1L), "completed publication")
  expect_error(snapshot(label = "dsOther"), "domain")
  published <- spec
  published$steps[[1]]$type <- "publish_asset"
  published$steps[[1]]$publish_kind <- "synthetic"
  published$.dshpc_runtime_identity <- dsHPC:::.dshpc_runtime_identity(published, "dsHPC")
  dsHPC:::.store_update_job(db, "job_provenance", state = "PUBLISHED",
    spec_json = as.character(jsonlite::toJSON(published, auto_unbox = TRUE, null = "null")))
  expect_match(snapshot(publication = 1L)$publication, "^[a-f0-9]{64}$")
  expect_identical(snapshot(publication = 1)$publication,
    digest::digest(list(job_id = "job_provenance", step_index = 1L,
      publisher = "synthetic"), algo = "sha256"))
  dsHPC:::.store_update_job(db, "job_provenance",
    spec_json = as.character(jsonlite::toJSON(spec, auto_unbox = TRUE, null = "null")))
  dsHPC:::.store_update_job(db, "job_provenance", state = "RUNNING")
  expect_error(snapshot(), "terminal")
  dsHPC:::.store_update_job(db, "job_provenance", state = "FINISHED")
  original <- DBI::dbGetQuery(db, "SELECT manifest_json FROM outputs")$manifest_json[[1]]
  DBI::dbExecute(db, "UPDATE outputs SET manifest_json = '{}' ")
  expect_error(snapshot(), "manifest integrity")
  DBI::dbExecute(db, "UPDATE outputs SET manifest_json = ?", params = list(original))
  writeLines("changed", file)
  expect_error(snapshot(), "integrity")
})

test_that("the exported R API signs and verifies a terminal job without leaking parameters", {
  python <- Sys.getenv("DSHPC_TEST_PYTHON", unset = "/workspace/dsimaging/venv-hpc/bin/python")
  skip_if_not(file.exists(python), "Python cryptography environment unavailable")
  home <- setup_test_home()
  withr::local_options(list(dshpc.home = home))
  on.exit(cleanup_test_home(home), add = TRUE)
  Sys.chmod(home, "0700")
  identity <- setup_signed_test_policy(home)
  private <- file.path(identity$identity_dir, "controller.pem")
  public <- file.path(home, "public.pem")
  processx::run(python, c("-c", paste(
    "import sys; from pathlib import Path; from cryptography.hazmat.primitives import serialization as s;",
    "k=s.load_pem_private_key(Path(sys.argv[1]).read_bytes(),None);",
    "Path(sys.argv[2]).write_bytes(k.public_key().public_bytes(s.Encoding.PEM,s.PublicFormat.SubjectPublicKeyInfo))"),
    private, public), timeout = 10)
  signer <- dsHPC::ds_provenance_signer(private, "https://site.example/builder", python)
  spec <- make_test_spec()
  spec$.dshpc_provider <- "dsHPC"
  spec$.dshpc_runtime_revision <- getOption("dshpc.runtime_revision")
  spec$.dshpc_runtime_identity <- dsHPC:::.dshpc_runtime_identity(spec, "dsHPC")
  db <- dsHPC:::.db_connect()
  on.exit(dsHPC:::.db_close(db), add = TRUE)
  dsHPC:::.store_create_job(db, "job_export", "owner", spec, 1L)
  dsHPC:::.store_update_job(db, "job_export", state = "FAILED",
    finished_at = "2026-12-03T00:00:01Z")
  dest <- file.path(home, "export")
  expect_identical(trusted_hpc_call(dsHPC::ds_export_provenance, "job_export", dest,
    "dsHPC_test", signer), normalizePath(dest))
  expect_true(dsHPC::ds_verify_provenance(dest, public, python,
    expected_builder = "https://site.example/builder"))
  writeLines("{}", file.path(dest, "run.json"))
  expect_error(dsHPC::ds_verify_provenance(dest, public, python,
    expected_builder = "https://site.example/builder"), "verification failed")
})
