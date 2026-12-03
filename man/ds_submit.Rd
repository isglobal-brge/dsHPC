\name{ds_submit}
\alias{ds_submit}
\title{Submit a Server-Built Workflow}
\usage{
ds_submit(job, session_env = NULL, unit_selection = NULL,
  tracking_id = NULL, tracking_role = c("child", "primary"),
  tracking_finalize = FALSE)
}
\arguments{
\item{job}{A job specification from ds_job().}
\item{session_env}{Owning DataSHIELD session environment.}
\item{unit_selection}{Optional sealed execution-unit selection.}
\item{tracking_id}{Optional explicit logical root.}
\item{tracking_role}{Child or primary role for an explicit root.}
\item{tracking_finalize}{Whether this primary completes publication.}
}
\value{A server-only submission handle. Its bearer must remain private.}
\description{Submit a decoded specification directly from an installed trusted
domain package, with actual-caller authorization and domain-label inference.}
\details{Domain code authorizes inputs and composes fixed workflows. A global
job obtains shared logical tracking; private jobs retain capability-scoped
behavior. The builder is not a registered DataSHIELD method. Explicit primary
tracking jobs require immutable fingerprints, as in hpcSubmitInternal().}
\seealso{\code{\link{ds_job}}, \code{\link{hpcSubmitInternal}}}
