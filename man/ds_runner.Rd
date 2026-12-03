\name{ds_runner}
\alias{ds_runner}
\alias{ds_param}
\alias{ds_input}
\alias{ds_output}
\alias{ds_input_file}
\alias{ds_output_ref}
\alias{ds_publication}
\alias{ds_test_runner}
\title{Typed Server-Package Runner Contracts}
\usage{
ds_runner(name, command, args = c("--request", "{request_file}",
  "--output", "{output_dir}"), params = list(), inputs = list(),
  outputs = list(), resources = list(memory_mb = 256L, cpu_slots = 1L),
  timeout_secs = 60, protocol = c("request_v1", "argv_v1"), env = list())
ds_param(type = c("string", "number", "integer", "boolean"),
  required = TRUE, min = NULL, max = NULL, enum = NULL, max_length = 4096L)
ds_input(kind = "file", file = NULL, required = TRUE)
ds_output(file, kind = "file", schema = NULL, required = TRUE)
ds_input_file(path, kind = "file", sha256 = NULL)
ds_output_ref(node, output)
ds_publication(reference, kind = "domain_reference")
ds_test_runner(runner, params = list(), artifacts = list(), execute)
}
\arguments{
\item{name}{Registry name with letters, numbers and underscores.}
\item{command}{Approved executable name or absolute path.}
\item{args}{Character argv vector, never a shell command.}
\item{params}{Named parameter schemas for a runner; named scalar values for a test.}
\item{inputs,outputs}{Named input/output contracts.}
\item{resources}{Named resource demands such as memory_mb, cpu_slots and gpus.}
\item{timeout_secs}{Finite positive execution timeout in seconds.}
\item{protocol}{Request JSON protocol or legacy argv protocol.}
\item{env}{Allowlisted non-secret runtime knobs.}
\item{type}{Parameter primitive type.}
\item{required}{Whether the parameter or file must be present.}
\item{min,max}{Inclusive numeric parameter bounds.}
\item{enum}{Optional permitted values.}
\item{max_length}{Maximum string bytes.}
\item{kind}{Domain input/output/reference kind.}
\item{file}{Confined relative filename; optional upstream lookup for inputs.}
\item{schema}{Domain schema identifier, validated semantically by its publisher.}
\item{path}{Existing regular authorized file without symbolic links.}
\item{sha256}{Optional expected lowercase SHA-256 digest.}
\item{node,output}{Upstream DAG node and declared output port.}
\item{reference}{Bounded opaque domain reference, never a path or credential.}
\item{runner}{Runner declaration to test.}
\item{artifacts}{Named immutable input descriptors from ds_input_file().}
\item{execute}{Synthetic in-process callback function(request, output_dir).}
}
\value{A validated contract or descriptor. ds_test_runner() returns output kinds,
schema identifiers, content hashes and byte counts, excluding temporary paths.}
\description{Pure server-package declarations for argv-only execution and typed
files. Builders are exported R functions, not remote DataSHIELD methods.}
\details{The request protocol passes private parameters and staged input descriptors
in JSON. Shell and inline interpreter execution are rejected. Input staging
checks content hashes and uses pseudonymous filenames. Output contracts verify
confinement, required regular files and JSON syntax. Domain publishers must
validate scientific schema, membership and provenance. Arbitrary output is not
client-safe. ds_test_runner() uses synthetic fixtures, removes its temporary
files, and never starts a worker; it does not prove backend isolation.}
\seealso{\code{\link{ds_job}}, \code{\link{ds_submit}}, \code{\link{register_dshpc_runner}},
\code{\link{register_dshpc_publisher}}}
