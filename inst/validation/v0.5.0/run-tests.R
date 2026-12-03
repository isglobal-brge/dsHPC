# Run from a package root with the matching package installed in R_LIBS_USER.
# DSHPC_TEST_PYTHON selects an existing Python with cryptography for delegation.
args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 2L) stop("Usage: run-tests.R PACKAGE OUTPUT_DIRECTORY")
package <- args[[1L]]
if (!package %in% c("dsHPC", "dsHPCClient")) stop("Unexpected package")
directory <- normalizePath(args[[2L]], mustWork = TRUE)
suppressPackageStartupMessages(library(package, character.only = TRUE))
result <- testthat::test_dir("tests/testthat", reporter = "summary",
  stop_on_failure = FALSE)
rows <- as.data.frame(result)
# testthat embeds rich condition objects in a list column; keep the portable
# scalar counts/timings and test names in CSV, with detailed failures in stdout.
flat <- rows[, !vapply(rows, is.list, logical(1)), drop = FALSE]
utils::write.csv(flat, file.path(directory, paste0(package, "-tests.csv")),
  row.names = FALSE)
counts <- colSums(rows[, c("failed", "error", "warning", "skipped", "passed")])
print(counts)
if (any(rows$failed > 0L | rows$error)) quit(status = 1L)
