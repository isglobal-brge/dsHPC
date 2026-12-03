# Administrator capability setup, called once by the installed server profile.
prepare_pipeline_examples <- function(images,
    executables = c(nextflow = "/opt/nextflow/nextflow",
      snakemake = "/opt/snakemake/bin/snakemake", monai = "/usr/bin/python3"),
    python = "/usr/bin/python3", bundles = NULL,
    map_args = "/opt/holoscan/app/app.py") {
  kinds <- c("nextflow", "snakemake", "monai")
  stopifnot(is.character(images), setequal(names(images), kinds),
    is.character(executables), setequal(names(executables), kinds))
  versions <- c(nextflow = "24.10.4", snakemake = "8.29.1", monai = "1.0.0")
  entrypoints <- c(nextflow = "main.nf", snakemake = "Snakefile", monai = "app.json")
  for (kind in kinds) {
    directory <- if (is.null(bundles)) system.file("workflows", kind,
      package = "dsPipelineExamples") else bundles[[kind]]
    files <- if (kind == "monai") c("app.json", "pkg.json") else entrypoints[[kind]]
    runner <- dsHPC::ds_pipeline_runner(paste0("dsPipelineExamples_", kind),
      kind = kind, version = versions[[kind]], image = images[[kind]],
      executable = executables[[kind]], python = python,
      bundle = dsHPC::ds_pipeline_bundle(directory, files),
      entrypoint = entrypoints[[kind]],
      map_args = if (kind == "monai") map_args else character(),
      params = list(scale = dsHPC::ds_param("number", min = 1, max = 10)),
      inputs = list(table = dsHPC::ds_input("table")),
      outputs = list(metrics = dsHPC::ds_output("metrics.json", "json", "synthetic_metrics_v1")),
      resources = list(cpu_slots = 1L, memory_mb = 1024L), timeout_secs = 60)
    dsHPC::register_dshpc_runner(runner, overwrite = TRUE)
  }
  invisible(TRUE)
}

# Only this closed operation is on the DataSHIELD allowlist. It accepts neither
# a runner specification nor a path, image, workflow text, credential or argv.
pipelineExampleDS <- function(kind) {
  expression <- substitute(kind)
  if (!(is.atomic(expression) || is.symbol(expression)))
    stop("kind must be a literal value or server symbol.", call. = FALSE)
  if (!is.character(kind) || length(kind) != 1L || is.na(kind) ||
      !kind %in% c("nextflow", "snakemake", "monai"))
    stop("Unknown synthetic operation.", call. = FALSE)
  job <- dsHPC::ds_job(label = "dsPipelineExamples", visibility = "global",
    steps = list(dsHPC::ds_step_run_artifact(paste0("dsPipelineExamples_", kind),
      params = list(scale = 2), artifacts = list(table = dsHPC::ds_input_file(
        system.file("extdata", "synthetic.csv", package = "dsPipelineExamples"), "table"))),
      dsHPC::ds_step_safe_summary()))
  handle <- dsHPC::ds_submit(job)
  handle$tracking_id
}
