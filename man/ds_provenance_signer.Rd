\name{ds_provenance_signer}
\alias{ds_provenance_signer}
\title{Configure an optional provenance signer}
\usage{ds_provenance_signer(private_key_file, builder_id, python)}
\arguments{
\item{private_key_file}{Private Ed25519 PEM file on the control host.}
\item{builder_id}{Stable absolute HTTPS or URN identifier for the site builder.}
\item{python}{Absolute Python executable with cryptography installed.}
}
\value{A signer configuration for \code{ds_export_provenance}.}
\description{Configures the optional offline provenance signer. Key files require mode 0600 or stricter and remain on the data node.}
