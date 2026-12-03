\name{ds_verify_provenance}
\alias{ds_verify_provenance}
\title{Verify a signed dsHPC provenance bundle}
\usage{
ds_verify_provenance(directory, public_key_file, python,
  expected_builder, artifacts = character())
}
\arguments{
\item{directory}{Export directory.}
\item{public_key_file}{Independently trusted Ed25519 public PEM file.}
\item{python}{Absolute Python executable with cryptography installed.}
\item{artifacts}{Optional named character vector mapping exported subject aliases, such as output_001, to local files.}
\item{expected_builder}{Expected builder URI, trusted with the public key.}
}
\value{TRUE invisibly on success; an error on any failed check.}
\description{Pins an independently supplied public key, verifies DSSE signatures and both metadata files, and optionally compares actual artifact bytes by digest.}
\details{Verifies the dsHPC export structure, not scientific validity, hardware attestation, a SLSA level, or general JSON-LD/RO-Crate conformance.}
