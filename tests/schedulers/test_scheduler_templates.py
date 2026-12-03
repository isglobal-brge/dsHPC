"""Run: python3 -m unittest discover -s tests/schedulers -v."""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
ADAPTER = ROOT / "inst" / "schedulers" / "dshpc_scheduler.py"
if not ADAPTER.exists():
    ADAPTER = Path(os.environ["DSHPC_SCHEDULER_ADAPTER"])
spec = importlib.util.spec_from_file_location("scheduler_adapter", ADAPTER)
adapter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(adapter)
AWS_ID = "01234567-89ab-cdef-0123-456789abcdef"
DIGEST = "sha256:" + "a" * 64


class SchedulerTemplateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="dshpc-scheduler-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        fixture = self.bin / "fake_scheduler.py"
        shutil.copyfile(Path(__file__).with_name("fake_scheduler.py"), fixture)
        fixture.write_text("#!" + sys.executable + "\n" + fixture.read_text().split("\n", 1)[1])
        fixture.chmod(0o700)
        for name in set(sum((list(v) for v in adapter.COMMANDS.values()), [])):
            (self.bin / name).symlink_to(fixture.name)
        self.step = self.root / "step with spaces"
        self.step.mkdir()
        self.script = self.step / "run_step.sh"
        self.script.write_text("#!/bin/sh\nexit 0\n")
        self.config = self.root / "scheduler.json"
        self.env = {"PATH": str(self.bin) + ":/usr/bin:/bin", "DSHPC_JOB_ID": "job-opaque-id",
                    "DSHPC_STEP_INDEX": "1", "DSHPC_STEP_DIR": str(self.step),
                    "DSHPC_LOCAL_STEP_DIR": str(self.step), "DSHPC_STEP_SCRIPT": str(self.script),
                    "DSHPC_CPU_SLOTS": "4", "DSHPC_MEMORY_MB": "4096", "DSHPC_GPUS_REQUESTED": "2",
                    "DSHPC_TIMEOUT_SECS": "61", "DSHPC_BACKEND_COMMAND_TIMEOUT_SECS": "2",
                    "DSHPC_BACKEND_MAX_OUTPUT_BYTES": "65536", "SECRET_SESSION_TOKEN": "do-not-forward"}
        self.replies = {}

    def configure(self, scheduler, **fields):
        self.scheduler = scheduler
        cfg = {"schema_version": 1, "scheduler": scheduler, "commands": {
            name: str(self.bin / name) for name in adapter.COMMANDS[scheduler]}}
        if scheduler == "sge":
            cfg.update(parallel_environment="smp", gpu_resource="gpu", memory_resource="mem_free")
        if scheduler == "aws_batch":
            cfg.update(queue="approved-queue", region="eu-west-1", job_definition="approved:7",
                       image_digest=DIGEST, network_isolation_confirmed=True)
        cfg.update(fields)
        self.config.write_text(json.dumps(cfg))
        self.config.chmod(0o600)
        return cfg

    def run_adapter(self, action, job_id=None, timeout=4):
        (self.bin / "fixture.json").write_text(json.dumps(self.replies))
        args = [sys.executable, str(ADAPTER), "--scheduler", self.scheduler, "--config", str(self.config), action]
        if job_id is not None:
            args.append(job_id)
        return subprocess.run(args, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, timeout=timeout)

    def calls(self):
        path = self.bin / "calls.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def reply(self, name, stdout="", **rest):
        self.replies[name] = dict(stdout=stdout, **rest)

    def expect_status(self, expected, job_id="42"):
        result = self.run_adapter("status", job_id)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), expected)

    def expect_unknown(self, job_id="42", action="status"):
        result = self.run_adapter(action, job_id)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertNotIn("do-not-forward", result.stderr)

    def test_pbs_submit_resources_and_environment(self):
        self.configure("pbs", queue="normal", project="project")
        self.reply("qsub", "42.server\n")
        result = self.run_adapter("submit")
        self.assertEqual((result.returncode, result.stdout), (0, "42.server\n"))
        args = self.calls()[0]["argv"]
        self.assertIn("select=1:ncpus=4:mem=4096mb:ngpus=2", args)
        self.assertIn("walltime=00:01:01", args)
        self.assertIn("normal", args)
        self.assertIn("project", args)
        self.assertEqual(args[-1], str(self.step / "scheduler-run.sh"))
        self.assertNotIn("SECRET_SESSION_TOKEN", self.calls()[0]["environment"])

    def test_torque_submit_resources(self):
        self.configure("torque")
        self.reply("qsub", "42.server\n")
        self.assertEqual(self.run_adapter("submit").returncode, 0)
        args = self.calls()[0]["argv"]
        self.assertIn("nodes=1:ppn=4:gpus=2", args)
        self.assertIn("mem=4096mb", args)

    def test_pbs_and_torque_statuses(self):
        for scheduler in ("pbs", "torque"):
            self.configure(scheduler)
            for state, expected in (("Q", "PENDING"), ("H", "PENDING"), ("R", "RUNNING"),
                                    ("E", "RUNNING"), ("S", "RUNNING"), ("F", "SUCCEEDED 0"), ("C", "SUCCEEDED 0")):
                with self.subTest(scheduler=scheduler, state=state):
                    self.reply("qstat", f"Job Id: 42.server\n    job_state = {state}\n    Exit_status = 0\n")
                    self.expect_status(expected, "42.server")
            self.reply("qstat", "Job Id: 42.server\n    job_state = C\n    exit_status = 9\n")
            self.expect_status("FAILED 9", "42.server")
            self.assertEqual("-x" in self.calls()[-1]["argv"], scheduler == "pbs")

    def test_pbs_missing_accounting_and_unknown_are_not_success(self):
        self.configure("pbs")
        for body in ("", "Job Id: 42\n job_state = F\n", "Job Id: 42\n job_state = ?\n",
                     "Job Id: 999\n job_state = F\n Exit_status = 0\n",
                     "Job Id: 42\n job_state = F\n job_state = R\n Exit_status = 0\n"):
            with self.subTest(body=body):
                self.reply("qstat", body)
                self.expect_unknown()
        self.reply("qstat", "", stderr="Unknown Job Id", code=153)
        self.expect_unknown()

    def test_sge_submit_resources(self):
        self.configure("sge")
        self.reply("qsub", "42\n")
        self.assertEqual(self.run_adapter("submit").returncode, 0)
        args = self.calls()[0]["argv"]
        for required in ("-terse", "h_rt=00:01:01", "h_vmem=1024M", "mem_free=1024M", "gpu=2", "smp"):
            self.assertIn(required, args)
        self.assertEqual(args[args.index("-pe") + 2], "4")

    def test_sge_requires_configured_parallel_environment_and_gpu(self):
        for missing in ("parallel_environment", "gpu_resource"):
            cfg = self.configure("sge")
            del cfg[missing]
            self.config.write_text(json.dumps(cfg))
            self.expect_unknown(job_id=None, action="submit")
        self.assertEqual(self.calls(), [])

    def test_sge_rounds_per_slot_resources_up(self):
        self.configure("sge", gpu_per_slot=True)
        self.env.update(DSHPC_MEMORY_MB="4097", DSHPC_GPUS_REQUESTED="5")
        self.reply("qsub", "42\n")
        self.assertEqual(self.run_adapter("submit").returncode, 0)
        self.assertIn("h_vmem=1025M", self.calls()[0]["argv"])
        self.assertIn("gpu=2", self.calls()[0]["argv"])

    def test_sge_live_states(self):
        self.configure("sge")
        for state, expected in (("qw", "PENDING"), ("hqw", "PENDING"), ("r", "RUNNING"), ("s", "RUNNING")):
            with self.subTest(state=state):
                self.reply("qstat", f'<job_info><queue_info><job_list state="running"><JB_job_number>42</JB_job_number><state>{state}</state></job_list></queue_info></job_info>')
                self.expect_status(expected)

    def test_sge_accounting_completion(self):
        self.configure("sge")
        self.reply("qstat", "<job_info><queue_info/><job_info/></job_info>")
        for failed, code, expected in ((0, 0, "SUCCEEDED 0"), (0, 7, "FAILED 7"), (100, 0, "FAILED 1")):
            self.reply("qacct", f"===================\njobnumber    42\ntaskid    undefined\nfailed    {failed}\nexit_status    {code}\n")
            self.expect_status(expected)
        self.assertEqual(self.calls()[-1]["argv"], ["-j", "42"])

    def test_sge_missing_accounting_and_malformed_xml(self):
        self.configure("sge")
        self.reply("qstat", "<job_info/>")
        self.reply("qacct", "error: job id 42 not found", code=1)
        self.expect_unknown()
        self.reply("qstat", '<!DOCTYPE x [<!ENTITY x "boom">]><job_info>&x;</job_info>')
        self.expect_unknown()
        self.reply("qstat", "<unexpected/>")
        self.expect_unknown()

    def test_lsf_submit_resources_and_safe_path(self):
        self.configure("lsf")
        self.reply("bsub", "Job <42> is submitted to default queue <normal>.\n")
        self.assertEqual(self.run_adapter("submit").stdout, "42\n")
        args = self.calls()[0]["argv"]
        for required in ("4096MB", "span[hosts=1] rusage[mem=4096MB/job]", "num=2:mode=exclusive_process", "none"):
            self.assertIn(required, args)
        self.assertEqual(args[args.index("-W") + 1], "2")
        import shlex
        self.assertEqual(args[-2:], ["/bin/sh", shlex.quote(str(self.step / "scheduler-run.sh"))])

    def test_lsf_status_mapping(self):
        self.configure("lsf")
        for state, code, expected in (("PEND", "-", "PENDING"), ("PSUSP", "-", "PENDING"),
                                     ("RUN", "-", "RUNNING"), ("USUSP", "-", "RUNNING"),
                                     ("DONE", "-", "SUCCEEDED 0"), ("DONE", "0", "SUCCEEDED 0"),
                                     ("EXIT", "130", "FAILED 130"), ("EXIT", "-", "FAILED 1")):
            with self.subTest(state=state, code=code):
                self.reply("bjobs", f"42|{state}|{code}\n")
                self.expect_status(expected)
        for body in ("42|UNKWN|-", "42|ZOMBI|-", "999|DONE|0", "", "42|DONE|0\n43|DONE|0"):
            self.reply("bjobs", body)
            self.expect_unknown()

    def test_condor_submit_file_resources(self):
        self.configure("htcondor")
        self.reply("condor_submit", "42.0 - 42.0\n")
        self.assertEqual(self.run_adapter("submit").stdout, "42.0\n")
        body = (self.step / "scheduler-submit.condor").read_text()
        for required in ("request_cpus = 4", "request_memory = 4096MB", "request_gpus = 2", "getenv = false",
                         "should_transfer_files = NO", "JobCurrentStartDate >= 61", "queue 1"):
            self.assertIn(required, body)
        self.assertEqual((self.step / "scheduler-submit.condor").stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.calls()[0]["argv"], ["-terse", str(self.step / "scheduler-submit.condor")])

    def test_condor_status_and_history(self):
        self.configure("htcondor")
        for state, expected in ((1, "PENDING"), (5, "PENDING"), (2, "RUNNING"), (6, "RUNNING"),
                                (7, "RUNNING"), (3, "RUNNING"), (4, "SUCCEEDED 0")):
            self.reply("condor_q", json.dumps([dict(ClusterId=42, ProcId=0, JobStatus=state, ExitBySignal=False, ExitCode=0)]))
            self.expect_status(expected, "42.0")
        self.reply("condor_q", "[]")
        self.reply("condor_history", json.dumps([dict(ClusterId=42, ProcId=0, JobStatus=4, ExitBySignal=False, ExitCode=5)]))
        self.expect_status("FAILED 5", "42.0")
        self.assertIn("-match", self.calls()[-1]["argv"])
        self.reply("condor_history", json.dumps([dict(ClusterId=42, ProcId=0, JobStatus=4, ExitBySignal=True, ExitSignal=9)]))
        self.expect_status("FAILED 137", "42.0")
        self.reply("condor_history", json.dumps([dict(ClusterId=42, ProcId=0, JobStatus=3)]))
        self.expect_status("CANCELLED 143", "42.0")

    def test_condor_unknown_never_completes(self):
        self.configure("htcondor")
        self.reply("condor_q", "[]")
        self.reply("condor_history", "[]")
        self.expect_unknown("42.0")
        for row in (dict(ClusterId=42, ProcId=0, JobStatus=4, ExitCode=0),
                    dict(ClusterId=42, ProcId=1, JobStatus=4, ExitBySignal=False, ExitCode=0),
                    dict(ClusterId=42, ProcId=0, JobStatus=99)):
            self.reply("condor_q", json.dumps([row]))
            self.expect_unknown("42.0")

    def test_condor_macro_in_path_is_rejected(self):
        self.configure("htcondor")
        self.env["DSHPC_STEP_DIR"] = "/tmp/$(malicious)"
        self.expect_unknown(job_id=None, action="submit")
        self.assertEqual(self.calls(), [])

    def aws_definition(self, image="registry.example/supervisor@" + DIGEST, **kwargs):
        return json.dumps({"jobDefinitions": [dict(jobDefinitionName="approved", revision=7, status="ACTIVE",
            type="container", containerProperties=dict(image=image, privileged=False), **kwargs)]})

    def test_aws_submit_checks_pin_and_native_resources(self):
        self.configure("aws_batch")
        self.reply("describe-job-definitions", self.aws_definition())
        self.reply("submit-job", json.dumps(dict(jobName="opaque", jobId=AWS_ID)))
        self.assertEqual(self.run_adapter("submit").stdout, AWS_ID + "\n")
        args = self.calls()[-1]["argv"]
        request = json.loads(args[args.index("--cli-input-json") + 1])
        self.assertEqual(request["jobDefinition"], "approved:7")
        self.assertEqual(request["timeout"], dict(attemptDurationSeconds=61))
        self.assertEqual(request["retryStrategy"], dict(attempts=1))
        self.assertEqual(request["containerOverrides"]["command"], ["/bin/sh", str(self.step / "scheduler-run.sh")])
        self.assertEqual(request["containerOverrides"]["resourceRequirements"], [
            dict(type="VCPU", value="4"), dict(type="MEMORY", value="4096"), dict(type="GPU", value="2")])
        self.env["DSHPC_TIMEOUT_SECS"] = "1"
        self.assertEqual(self.run_adapter("submit").returncode, 0)
        args = self.calls()[-1]["argv"]
        self.assertEqual(json.loads(args[args.index("--cli-input-json") + 1])["timeout"]["attemptDurationSeconds"], 60)

    def test_aws_rejects_unpinned_or_mismatched_definition(self):
        for fields in (dict(job_definition="approved"), dict(network_isolation_confirmed=False)):
            self.configure("aws_batch", **fields)
            self.expect_unknown(job_id=None, action="submit")
        self.configure("aws_batch")
        self.reply("describe-job-definitions", self.aws_definition(image="registry.example/supervisor:latest"))
        self.expect_unknown(job_id=None, action="submit")
        self.assertFalse(any(c["command"] == "submit-job" for c in self.calls()))

    def test_aws_statuses(self):
        self.configure("aws_batch")
        for state, expected in (("SUBMITTED", "PENDING"), ("RUNNABLE", "PENDING"), ("PENDING", "PENDING"),
                                ("STARTING", "RUNNING"), ("RUNNING", "RUNNING"), ("SUCCEEDED", "SUCCEEDED 0"), ("FAILED", "FAILED 1")):
            self.reply("describe-jobs", json.dumps(dict(jobs=[dict(jobId=AWS_ID, status=state, container=dict(exitCode=0))])))
            self.expect_status(expected, AWS_ID)
        self.reply("describe-jobs", json.dumps(dict(jobs=[dict(jobId=AWS_ID, status="FAILED", statusReason=adapter.CANCEL_REASON)])))
        self.expect_status("CANCELLED 143", AWS_ID)
        self.reply("describe-jobs", '{"jobs":[]}')
        self.expect_unknown(AWS_ID)

    def test_cancellation_calls_all_scheduler_clis_and_checks_exit(self):
        for scheduler, command, job in (("pbs", "qdel", "42.server"), ("torque", "qdel", "42.server"),
                                        ("sge", "qdel", "42"), ("lsf", "bkill", "42"),
                                        ("htcondor", "condor_rm", "42.0"), ("aws_batch", "terminate-job", AWS_ID)):
            with self.subTest(scheduler=scheduler):
                self.configure(scheduler)
                self.reply(command)
                result = self.run_adapter("cancel", job)
                self.assertEqual((result.returncode, result.stdout), (0, ""))
                self.assertIn(job, self.calls()[-1]["argv"])
                self.reply(command, stderr="private diagnostics do-not-forward", code=1)
                self.expect_unknown(job, action="cancel")

    def test_all_submit_commands_reject_malformed_or_multiple_ids(self):
        for scheduler, command in (("pbs", "qsub"), ("torque", "qsub"), ("sge", "qsub"),
                                   ("lsf", "bsub"), ("htcondor", "condor_submit")):
            self.configure(scheduler)
            for value in ("42\n43\n", "42; touch /tmp/unwanted\n", "warning\n42\n", ""):
                self.reply(command, value)
                self.expect_unknown(job_id=None, action="submit")

    def test_rejects_unsafe_job_ids_before_invoking_cli(self):
        for scheduler in adapter.SCHEDULERS:
            self.configure(scheduler)
            for value in ("-all", "42;rm", "42\n43", "../42"):
                self.expect_unknown(value)
                self.expect_unknown(value, action="cancel")
        self.assertEqual(self.calls(), [])

    def test_control_timeout_and_output_bound_all_operations(self):
        self.configure("pbs")
        self.env["DSHPC_BACKEND_COMMAND_TIMEOUT_SECS"] = "0.1"
        started = time.monotonic()
        for action, command, job in (("submit", "qsub", None), ("status", "qstat", "42"), ("cancel", "qdel", "42")):
            self.reply(command, sleep=2)
            self.expect_unknown(job, action=action)
        self.assertLess(time.monotonic() - started, 2)
        self.env["DSHPC_BACKEND_COMMAND_TIMEOUT_SECS"] = "2"
        self.env["DSHPC_BACKEND_MAX_OUTPUT_BYTES"] = "128"
        self.reply("qstat", repeat=10000)
        self.expect_unknown()

    def test_config_symlink_writable_unknown_and_duplicates_are_rejected(self):
        cfg = self.configure("pbs")
        self.config.chmod(0o666)
        self.expect_unknown()
        self.config.chmod(0o600)
        self.config.write_text(json.dumps(dict(cfg, unexpected=True)))
        self.expect_unknown()
        self.config.write_text('{"schema_version":1,"scheduler":"pbs","scheduler":"sge"}')
        self.expect_unknown()
        self.config.unlink()
        target = self.root / "actual.json"
        target.write_text(json.dumps(cfg))
        self.config.symlink_to(target)
        self.expect_unknown()
        self.assertEqual(self.calls(), [])

    def test_invalid_resources_never_submit(self):
        self.configure("pbs")
        for key in ("DSHPC_CPU_SLOTS", "DSHPC_MEMORY_MB", "DSHPC_TIMEOUT_SECS"):
            old = self.env[key]
            self.env[key] = "0"
            self.expect_unknown(None, action="submit")
            self.env[key] = old
        self.assertEqual(self.calls(), [])

    def test_job_wrapper_enforces_seconds_and_preserves_literal_path(self):
        self.configure("pbs")
        self.env["DSHPC_TIMEOUT_SECS"] = "1"
        self.script.write_text("#!/bin/sh\nexec sleep 5\n")
        self.reply("qsub", "42.server")
        self.assertEqual(self.run_adapter("submit").returncode, 0)
        wrapper = self.step / "scheduler-run.sh"
        self.assertEqual(wrapper.stat().st_mode & 0o777, 0o770)
        started = time.monotonic()
        result = subprocess.run(["/bin/sh", str(wrapper)], timeout=4, capture_output=True)
        self.assertEqual(result.returncode, 124)
        self.assertLess(time.monotonic() - started, 3)

    def test_fractional_runner_timeout_is_preserved_and_native_seconds_round_up(self):
        self.configure("pbs")
        self.env["DSHPC_TIMEOUT_SECS"] = "0.15"
        self.script.write_text("#!/bin/sh\nexec sleep 5\n")
        self.reply("qsub", "42.server")
        self.assertEqual(self.run_adapter("submit").returncode, 0)
        self.assertIn("walltime=00:00:01", self.calls()[-1]["argv"])
        wrapper = self.step / "scheduler-run.sh"
        self.assertIn("--kill-after=5 0.15", wrapper.read_text())
        started = time.monotonic()
        result = subprocess.run(["/bin/sh", str(wrapper)], timeout=3, capture_output=True)
        self.assertEqual(result.returncode, 124)
        self.assertLess(time.monotonic() - started, 2)
        for value in ("nan", "inf", "-1"):
            self.env["DSHPC_TIMEOUT_SECS"] = value
            self.expect_unknown(job_id=None, action="submit")

    def test_job_wrapper_respects_backend_path_mappings(self):
        self.configure("pbs")
        self.env["DSHPC_STEP_DIR"] = "/compute/jobs/step_001"
        self.env["DSHPC_STEP_SCRIPT"] = "/compute/jobs/step_001/run_step.sh"
        self.reply("qsub", "42.server")
        self.assertEqual(self.run_adapter("submit").returncode, 0)
        self.assertEqual(self.calls()[-1]["argv"][-1], "/compute/jobs/step_001/scheduler-run.sh")
        self.assertIn("/compute/jobs/step_001/run_step.sh", (self.step / "scheduler-run.sh").read_text())

    def test_aws_cpu_job_cannot_inherit_a_definition_gpu_request(self):
        self.configure("aws_batch")
        self.env["DSHPC_GPUS_REQUESTED"] = "0"
        definition = json.loads(self.aws_definition())
        definition["jobDefinitions"][0]["containerProperties"]["resourceRequirements"] = [dict(type="GPU", value="1")]
        self.reply("describe-job-definitions", json.dumps(definition))
        self.expect_unknown(job_id=None, action="submit")
        self.assertFalse(any(c["command"] == "submit-job" for c in self.calls()))


if __name__ == "__main__":
    unittest.main()
