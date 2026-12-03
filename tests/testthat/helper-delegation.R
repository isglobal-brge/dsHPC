# Synthetic identities for external-adapter tests only. Never production keys.
signed_test_python <- function() {
  python <- Sys.getenv("DSHPC_TEST_PYTHON", unset = "")
  if (!nzchar(python)) python <- unname(Sys.which("python3"))
  if (!nzchar(python)) testthat::skip("Signing tests require Python >= 3.9 with cryptography >= 41")
  ready <- tryCatch(processx::run(python, c("-c", paste(
    "import sys, cryptography;",
    "from cryptography.hazmat.primitives.asymmetric import ed25519;",
    "assert sys.version_info >= (3, 9);",
    "assert int(cryptography.__version__.split('.')[0]) >= 41;",
    "ed25519.Ed25519PrivateKey.generate()")),
    error_on_status = FALSE, timeout = 10), error = function(e) NULL)
  if (is.null(ready) || ready$status != 0L)
    testthat::skip("Signing tests require Python >= 3.9 with cryptography >= 41")
  python
}

setup_signed_test_policy <- function(home, mode = "trusted") {
  python <- signed_test_python()
  directory <- file.path(home, "test-supervisor-identity")
  dir.create(directory, showWarnings = FALSE, mode = "0700")
  module <- system.file("delegation", package = "dsHPC")
  result <- processx::run(python, c("-c", paste(
    "import sys,json,pathlib; sys.path.insert(0,sys.argv[1]); import dshpc_delegation as d;",
    "from cryptography.hazmat.primitives.asymmetric import ed25519;",
    "root=pathlib.Path(sys.argv[2]); a=ed25519.Ed25519PrivateKey.generate(); b=ed25519.Ed25519PrivateKey.generate();",
    "d.write_private_key(root/'controller.pem',a); d.write_private_key(root/'supervisor.pem',b); c=ed25519.Ed25519PrivateKey.generate(); d.write_private_key(root/'authority.pem',c);",
    "print(json.dumps({'controller_public':d.public(a),'supervisor_public':d.public(b),'authority_public':d.public(c)}))"),
    module, directory), error_on_status = TRUE, timeout = 10)
  keys <- jsonlite::fromJSON(result$stdout)
  policy <- list(mode = "trusted", production = FALSE,
    controller_private_key_file = file.path(directory, "controller.pem"),
    supervisor_public_key = keys$supervisor_public,
    max_input_bytes = 1024^2, max_output_bytes = 1024^2)
  if (identical(mode, "confidential")) {
    policy$mode <- "confidential"
    policy$verifier <- "simulated"
    policy$image_digest <- paste0("sha256:", strrep("a", 64L))
    policy$simulated_authority_public_key <- keys$authority_public
    policy$broker_directory <- file.path(home, "test-data-node-broker")
    policy$bootstrap_command <- "/usr/bin/true"
  }
  policy_file <- file.path(home, "delegation-test-policy.json")
  writeLines(jsonlite::toJSON(policy, auto_unbox = TRUE), policy_file)
  Sys.chmod(policy_file, "0600")
  # Kept outside artifact trees and compute container mounts.
  signer <- file.path(directory, "sign-result")
  script <- system.file("delegation", "dshpc_delegation.py", package = "dsHPC")
  writeLines(c("#!/bin/sh", "set -eu", paste(
    shQuote(python), shQuote(script), "sign-result",
    "--request \"$1/delegation-request.json\"",
    "--controller-public", shQuote(keys$controller_public),
    "--signer-private", shQuote(file.path(directory, "supervisor.pem")),
    "--output \"$1/output\" --receipt \"$1/delegation-result.json\"")), signer)
  Sys.chmod(signer, "0700")
  withr::local_options(list(dshpc.delegation_policy_file = policy_file,
    dshpc.delegation_python = python), .local_envir = parent.frame())
  invisible(list(policy_file = policy_file, python = python, signer = signer,
    controller_public = keys$controller_public, identity_dir = directory))
}

delegation_test_sign_command <- function(home) {
  shQuote(file.path(home, "test-supervisor-identity", "sign-result"))
}

sign_test_result <- function(home, jid, sidx) {
  result <- processx::run(file.path(home, "test-supervisor-identity", "sign-result"),
    file.path(home, "artifacts", jid, sprintf("step_%03d", sidx)),
    timeout = 10, error_on_status = FALSE)
  if (result$status != 0L) stop("Test result signing failed: ", result$stderr)
  invisible(result)
}
