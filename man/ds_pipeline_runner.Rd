\name{ds_pipeline_runner}
\alias{ds_pipeline_runner}
\title{Declare a pinned standard pipeline runner}
\usage{
ds_pipeline_runner(name, kind = c("nextflow", "snakemake", "monai"),
  version, image, bundle, entrypoint, executable,
  python = "/usr/bin/python3", map_args = character(), params = list(),
  inputs = list(), outputs = list(),
  resources = list(memory_mb = 1024L, cpu_slots = 1L),
  timeout_secs = 3600, network = c("none", "site"))
}
\arguments{
\item{name}{Registry name.}
\item{kind}{Nextflow, Snakemake or MONAI Application Package adapter.}
\item{version}{Exact engine version, or MAP application version.}
\item{image}{Preinstalled OCI image reference pinned by SHA-256 digest.}
\item{bundle}{Pinned workflow source from \code{ds_pipeline_bundle()}.}
\item{entrypoint}{Relative workflow entrypoint, or app.json for monai.}
\item{executable}{Absolute engine/application executable inside the image.}
\item{python}{Absolute Python 3 executable inside the image.}
\item{map_args}{Approved static application argv matching the MAP manifest.}
\item{params, inputs, outputs}{Typed contracts as in \code{ds_runner()}.}
\item{resources, timeout_secs}{Resource demands and bounded runtime.}
\item{network}{none (default) or explicit opt-in to site connectivity.}
}
\value{An optional runner declaration for \code{register_dshpc_runner()}.}
\description{Runs pinned installed workflows under dsHPC artifact contracts. Registration remains restricted to trusted domain packages. All dependencies must be preinstalled. Network isolation requires a capable dsHPC container backend.}
\seealso{\code{ds_runner()}, \code{ds_pipeline_bundle()}}
