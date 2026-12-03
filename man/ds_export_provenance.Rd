\name{ds_export_provenance}
\alias{ds_export_provenance}
\title{Export signed provenance for a completed job or publication}
\usage{
ds_export_provenance(job_id, destination, required_label, signer,
  public_parameters = list(), publication_step = NULL)
}
\arguments{
\item{job_id}{Private job identifier retained by the domain package.}
\item{destination}{New directory below an existing private server directory.}
\item{required_label}{Exact job domain label.}
\item{signer}{Configuration returned by \code{ds_provenance_signer}.}
\item{public_parameters}{Named list of step indices to explicitly approved parameter names, for example \code{list(`1` = "threshold")}.}
\item{publication_step}{Optional completed publication step index. The export describes its job lineage, not unregistered domain storage.}
}
\value{Invisibly, the private export directory.}
\description{Trusted server-package API, never a DataSHIELD method. Emits Workflow Run RO-Crate and signed in-toto/SLSA provenance. Requires a sealed runtime that still matches the submitted job and verifies output content.}
\details{Data stay on the server. Names, paths, identities, logs and parameter values are excluded by default. Digests and workflow metadata are themselves private. The domain must authorize access and review any parameter allowlist. Publication exports cover the registered outputs of the publication's job.}
