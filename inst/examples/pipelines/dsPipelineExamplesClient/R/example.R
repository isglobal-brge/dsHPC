ds.pipeline.example <- function(kind = c("nextflow", "snakemake", "monai"), datasources) {
  kind <- match.arg(kind)
  values <- DSI::datashield.aggregate(datasources, call("pipelineExampleDS", kind))
  vapply(values, function(value) {
    if (!is.character(value) || length(value) != 1L || is.na(value) ||
        !grepl("^trk_[A-Za-z0-9_-]+$", value))
      stop("The server did not return a public tracking identifier.", call. = FALSE)
    value
  }, character(1))
}
