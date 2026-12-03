# ANALYST ONLY. Run after normal DataSHIELD login supplies `conns`.
# The optional example capability must already be prepared on each server.
pipeline_jobs <- lapply(c("nextflow", "snakemake", "monai"), function(kind) {
  ids <- dsPipelineExamplesClient::ds.pipeline.example(kind, datasources = conns)
  dsHPCClient::ds.hpc.wait(conns, ids, timeout = 120, poll_interval = 1)
  list(ids = ids, status = dsHPCClient::ds.hpc.status(conns, ids),
    result = dsHPCClient::ds.hpc.result(conns, ids),
    outputs = dsHPCClient::ds.hpc.outputs(conns, ids))
})
names(pipeline_jobs) <- c("nextflow", "snakemake", "monai")
pipeline_jobs
