#' Configure an optional standard scheduler adapter
#'
#' Returns existing external-backend configuration fields for an administrator
#' to include in the worker YAML. It does not submit jobs or change options.
#' The administrator JSON file is read by the adapter on each control request.
#' See the installed `schedulers/README.md` for deployment requirements and
#' example configurations. No scheduler or Python installation is needed unless
#' a template is selected.
#'
#' @param scheduler One of `pbs`, `torque`, `sge`, `lsf`, `htcondor`, `aws_batch`.
#' @param config_file Absolute path to the administrator-owned JSON configuration.
#' @param python Python 3 interpreter name or absolute path.
#' @return A named list with `executor_backend`, `external_submit_cmd`,
#'   `external_status_cmd` and `external_cancel_cmd` fields. Command values are
#'   literal argv vectors, suitable for the existing worker configuration.
#' @export
hpcSchedulerTemplate <- function(scheduler = c("pbs", "torque", "sge", "lsf", "htcondor", "aws_batch"),
                                 config_file, python = "python3") {
  scheduler <- match.arg(scheduler)
  if (!is.character(config_file) || length(config_file) != 1L || is.na(config_file) ||
      !startsWith(config_file, "/") || grepl("[\r\n]", config_file) ||
      !file.exists(config_file) || dir.exists(config_file) ||
      .dshpc_path_is_symlink(config_file))
    stop("Scheduler configuration must be an existing absolute regular file.", call. = FALSE)
  if (!is.character(python) || length(python) != 1L || is.na(python) ||
      !nzchar(python) || grepl("[\r\n]", python))
    stop("python must be one interpreter name or path.", call. = FALSE)
  interpreter <- .backend_resolve_cmd(python, "python3")
  if (!nzchar(interpreter)) stop("The scheduler template requires Python 3.", call. = FALSE)
  adapter <- system.file("schedulers", "dshpc_scheduler.py", package = "dsHPC")
  if (!nzchar(adapter)) stop("Scheduler adapter is not installed.", call. = FALSE)
  prefix <- c(interpreter, adapter, "--scheduler", scheduler,
    "--config", normalizePath(config_file, mustWork = TRUE))
  list(executor_backend = "external", external_submit_cmd = c(prefix, "submit"),
    external_status_cmd = c(prefix, "status"), external_cancel_cmd = c(prefix, "cancel"))
}
