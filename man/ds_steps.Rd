\name{ds_steps}
\alias{ds_steps}
\alias{ds_step_emit}
\alias{ds_step_run_artifact}
\alias{ds_step_publish_asset}
\alias{ds_step_publish_dataset}
\alias{ds_step_safe_summary}
\title{Build Durable dsHPC Steps}
\usage{
ds_step_emit(output_name, value = NULL)
ds_step_run_artifact(runner, config = list(), inputs = NULL,
  params = NULL, artifacts = list())
ds_step_publish_asset(target_dataset, asset_name, asset_type = "derived",
  publish_kind = "generic")
ds_step_publish_dataset(dataset_id, title, modality, publish_kind = "generic")
ds_step_safe_summary()
}
\arguments{
\item{output_name}{Server-side emitted output name.}
\item{value}{Small server-side value; not approved for client disclosure.}
\item{runner}{Registered runner name.}
\item{config}{Compatibility spelling for params.}
\item{inputs}{Upstream step or DAG node references.}
\item{params}{Named bounded finite scalar parameters. Use params or config.}
\item{artifacts}{Named authorized descriptors from ds_input_file().}
\item{target_dataset,dataset_id}{Domain dataset identifier.}
\item{asset_name,asset_type}{Domain asset name and kind.}
\item{publish_kind}{Registered publisher or explicit generic copy.}
\item{title,modality}{Domain dataset metadata.}
}
\value{A dshpc_step.}
\description{Pure constructors for installed server packages. Artifact steps run
approved subprocesses; publication and closed summaries run on the trusted
node. The nonfunctional assign_table, assign_resource, assign_expr and aggregate
session kinds are unsupported and rejected at submission.}
\seealso{\code{\link{ds_job}}, \code{\link{ds_runner}}, \code{\link{ds_step_publish}}}
