\name{ds_step_publish}
\alias{ds_step_publish}
\title{Create a Typed Domain Publication Step}
\usage{
ds_step_publish(publisher, outputs, config = list(), publisher_package = NULL)
}
\arguments{
\item{publisher}{Registered v2 publisher name; no generic fallback.}
\item{outputs}{Named output contracts from ds_output().}
\item{config}{Domain publication metadata retained on the server.}
\item{publisher_package}{Optional package to load in a fresh worker.}
}
\value{A session-plane dshpc_step.}
\description{Publication requires a registered validator and callback. Unknown
named publishers fail closed. Append this step after computation in a linear
job; return ds_publication() from the callback for an opaque reusable reference.}
\seealso{\code{\link{register_dshpc_publisher}}, \code{\link{ds_publication}}}
