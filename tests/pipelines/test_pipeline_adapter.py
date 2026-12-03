"""Synthetic CLI/evidence tests; no engine or image downloads."""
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
RESOURCES = Path(os.environ.get("DSHPC_TEST_RESOURCES", ROOT / "inst"))
SPEC = importlib.util.spec_from_file_location("pipeline", RESOURCES / "runners/pipeline_runner.py")
pipeline = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pipeline)


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.bundle = self.root / "bundle"
        self.bundle.mkdir()
        self.output = self.root / "output"
        self.output.mkdir()
        self.data = self.root / "data.csv"
        self.data.write_text("value\n1\n2\n3\n")
        self.request = {"schema_version": 1, "params": {"scale": 2}, "inputs": {
            "table": {"path": str(self.data), "sha256": pipeline.sha256(self.data), "kind": "table"}}}
        self.request_path = self.root / "request.json"
        self.request_path.write_text(json.dumps(self.request))

    def manifest(self, kind):
        entrypoint = "main.nf" if kind == "nextflow" else "Snakefile"
        (self.bundle / entrypoint).write_text("synthetic pinned workflow\n")
        engine = self.root / kind
        shutil.copyfile(ROOT / "tests/pipelines/fake_engine.py", engine)
        engine.chmod(0o700)
        entries = [{"file": entrypoint, "sha256": pipeline.sha256(self.bundle / entrypoint)}]
        digest = pipeline.hashlib.sha256("".join(e["sha256"] + " " + e["file"] + "\n" for e in entries).encode()).hexdigest()
        return {"schema_version": 1, "kind": kind,
                "version": "24.10.4" if kind == "nextflow" else "8.29.1",
                "executable": str(engine), "entrypoint": entrypoint,
                "bundle": {"files": entries, "sha256": digest},
                "resources": {"cpu_slots": 2, "memory_mb": 256}, "network": "none",
                "timeout_secs": 5}

    def run_adapter(self, manifest, timeout=5):
        path = self.root / "manifest.json"
        path.write_text(json.dumps(manifest))
        return subprocess.run([sys.executable, str(RESOURCES / "runners/pipeline_runner.py"),
                               "--manifest", str(path), "--request", str(self.request_path),
                               "--output", str(self.output)], capture_output=True, timeout=timeout)

    def test_nextflow_and_snakemake_cli_run_and_keep_parameters_as_data(self):
        for kind in ("nextflow", "snakemake"):
            with self.subTest(kind=kind):
                marker = self.root / "injected"
                payload = "$(touch " + str(marker) + "); 'quoted'"
                self.request["params"]["note"] = payload
                self.request["params"]["internal_link"] = True
                self.request_path.write_text(json.dumps(self.request))
                result = self.run_adapter(self.manifest(kind))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertFalse(marker.exists())
                self.assertEqual(json.loads((self.output / "metrics.json").read_text()), {"rows": 3, "total": 12})
                cli = json.loads((self.output / "stub-cli.json").read_text())
                self.assertNotIn(payload, cli["argv"])
                self.assertEqual(cli["params"]["note"], payload)
                self.assertEqual(list(self.output.glob(".dshpc-pipeline-*")), [])
                if kind == "nextflow":
                    self.assertIn("-offline", cli["argv"])
                    self.assertEqual(cli["offline"], "true")
                    config = cli["engine_config"]
                    self.assertIn("executor.cpus = 2", config)
                    self.assertIn("executor.memory = '256 MB'", config)
                else:
                    self.assertIn("mem_mb=256", cli["argv"])
                    self.assertIn("--executor", cli["argv"])
                    self.assertIn("--profile", cli["argv"])
                    self.assertNotIn("--use-conda", cli["argv"])

    def test_changed_engine_version_bundle_and_input_fail_closed(self):
        manifest = self.manifest("nextflow")
        manifest["version"] = "24.10.3"
        self.assertEqual(self.run_adapter(manifest).returncode, 125)
        manifest["version"] = "24.10.4"
        (self.bundle / "main.nf").write_text("changed")
        self.assertEqual(self.run_adapter(manifest).returncode, 125)
        manifest = self.manifest("nextflow")
        self.data.write_text("changed")
        result = self.run_adapter(manifest)
        self.assertEqual(result.returncode, 125)
        self.assertNotIn(str(self.data).encode(), result.stderr)
        self.assertFalse((self.output / "metrics.json").exists())

    def test_engine_keeps_supervised_timeout(self):
        self.request["params"]["sleep"] = True
        self.request_path.write_text(json.dumps(self.request))
        manifest = self.manifest("nextflow")
        manifest["timeout_secs"] = 0.2
        self.assertEqual(self.run_adapter(manifest).returncode, 124)
        self.assertFalse((self.output / "metrics.json").exists())
        self.assertEqual(list(self.output.glob(".dshpc-pipeline-*")), [])

    def test_cancellation_reaps_the_engine_and_private_scratch(self):
        self.request["params"]["sleep"] = True
        self.request_path.write_text(json.dumps(self.request))
        manifest_path = self.root / "manifest.json"
        manifest_path.write_text(json.dumps(self.manifest("nextflow")))
        process = subprocess.Popen([sys.executable, str(RESOURCES / "runners/pipeline_runner.py"),
            "--manifest", str(manifest_path), "--request", str(self.request_path),
            "--output", str(self.output)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 3
            while not (self.output / "stub-started").exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue((self.output / "stub-started").exists())
            child_pid = int((self.output / "stub-started").read_text())
            process.terminate()
            self.assertEqual(process.wait(timeout=3), 143)
            with self.assertRaises(ProcessLookupError):
                os.kill(child_pid, 0)
            self.assertEqual(list(self.output.glob(".dshpc-pipeline-*")), [])
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()

    def test_version_capture_bounds_output_and_kills_descendants(self):
        script = self.root / "bad-version.py"
        script.write_text(
            "import os,sys,time\n"
            "from pathlib import Path\n"
            "if os.fork() == 0:\n"
            "    time.sleep(0.5)\n"
            "    Path(sys.argv[2]).write_text('escaped')\n"
            "    raise SystemExit(0)\n"
            "if sys.argv[1] == 'overflow':\n"
            "    os.write(1, b'x' * 100000)\n"
            "time.sleep(10)\n")
        for mode, pattern in (("overflow", "limit"), ("timeout", "timed out")):
            with self.subTest(mode=mode):
                marker = self.root / mode
                with self.assertRaisesRegex(pipeline.Rejected, pattern):
                    pipeline.captured_version([sys.executable, str(script), mode, str(marker)],
                                              dict(os.environ), timeout=0.15, limit=1024)
                time.sleep(0.6)
                self.assertFalse(marker.exists())

    def test_map_manifest_and_argv_with_real_synthetic_application(self):
        source = RESOURCES / "examples/pipelines/dsPipelineExamples/inst/workflows/monai"
        app = self.root / "app.py"
        shutil.copyfile(source / "app.py", app)
        application = json.loads((source / "app.json").read_text())
        application["command"] = pipeline.shlex.join([sys.executable, str(app)])
        (self.bundle / "app.json").write_text(json.dumps(application))
        shutil.copyfile(source / "pkg.json", self.bundle / "pkg.json")
        checksums = {name: pipeline.sha256(self.bundle / name) for name in ("app.json", "pkg.json")}
        manifest = {"version": "1.0.0", "executable": sys.executable, "map_args": [str(app)], "timeout_secs": 60}
        scratch = self.root / "scratch"
        scratch.mkdir()
        env = dict(os.environ)
        argv = pipeline.map_argv(manifest, checksums, self.request_path, self.request,
                                 self.output, scratch, env, manifest_directory=self.bundle)
        result = subprocess.run(argv, env=env, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads((self.output / "metrics.json").read_text()), {"rows": 3, "total": 12})
        self.assertEqual([p.name for p in (scratch / "inputs").iterdir()], ["table"])
        (self.bundle / "app.json").write_text("{}")
        with self.assertRaisesRegex(pipeline.Rejected, "checksum"):
            pipeline.map_argv(manifest, checksums, self.request_path, self.request,
                              self.output, scratch, env, manifest_directory=self.bundle)
        application["command"] += " ; touch forbidden"
        (self.bundle / "app.json").write_text(json.dumps(application))
        checksums["app.json"] = pipeline.sha256(self.bundle / "app.json")
        with self.assertRaisesRegex(pipeline.Rejected, "shell operators"):
            pipeline.map_argv(manifest, checksums, self.request_path, self.request,
                              self.output, scratch, env, manifest_directory=self.bundle)


if __name__ == "__main__":
    unittest.main()
