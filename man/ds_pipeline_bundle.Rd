\name{ds_pipeline_bundle}
\alias{ds_pipeline_bundle}
\title{Pin an installed workflow bundle}
\usage{ds_pipeline_bundle(directory, files)}
\arguments{
\item{directory}{Installed, administrator-controlled bundle directory.}
\item{files}{Relative file names comprising the complete workflow source.}
}
\value{A pinned bundle for \code{ds_pipeline_runner()}.}
\description{Captures explicitly listed regular files. Changed files fail at staging and execution. This helper does not install software or grant access to data.}
