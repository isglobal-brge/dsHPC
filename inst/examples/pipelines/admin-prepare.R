# ADMINISTRATOR / SERVER PROFILE ONLY. First install the two optional example
# packages from this directory into their respective server/client R libraries.
# Preload images containing all dependencies and approved executable paths.
# Set these immutable image references in the server bootstrap environment.
images <- c(nextflow = Sys.getenv("DSHPC_EXAMPLE_NEXTFLOW_IMAGE"),
  snakemake = Sys.getenv("DSHPC_EXAMPLE_SNAKEMAKE_IMAGE"),
  monai = Sys.getenv("DSHPC_EXAMPLE_MAP_IMAGE"))
stopifnot(all(grepl("@sha256:[a-f0-9]{64}$", images)))
dsPipelineExamples::prepare_pipeline_examples(images)
# Expose only pipelineExampleDS from the installed domain DESCRIPTION alongside
# normal dsHPC methods. Use the existing supervised worker and site configuration.
# This is one-time capability preparation; no studies or analyses are registered.
