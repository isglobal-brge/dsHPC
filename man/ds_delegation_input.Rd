\name{ds_delegation_input}
\alias{ds_delegation_input}
\title{Declare a minimised input for delegation}
\usage{ds_delegation_input(path, kind = "file", crop = NULL, minimised = FALSE)}
\arguments{
\item{path}{Existing server-side regular file.}
\item{kind}{Declared domain input kind.}
\item{crop}{Optional named list of numeric \code{origin} and \code{size} vectors.}
\item{minimised}{Whether the domain applied its declared minimisation.}
}
\value{A file descriptor with a SHA-256 content digest and minimisation metadata.}
\description{Builds a file descriptor for artifact steps. Staging assigns opaque
names per job. The domain must perform cropping, minimisation and authorization
before creating this descriptor. Crop coordinates describe an already prepared ROI;
they do not anonymise data. Confidential staging encrypts the private request.}
