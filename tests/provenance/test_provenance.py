"""Synthetic offline provenance tests. No patient data or production keys."""
import copy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "inst" / "provenance"))
import dshpc_provenance as p
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey


class ProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.key = Ed25519PrivateKey.generate()
        self.private = self.root / "signer.pem"
        self.public = self.root / "trusted.pem"
        self.private.write_bytes(self.key.private_bytes(serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
        self.private.chmod(0o600)
        self.public.write_bytes(self.key.public_key().public_bytes(serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo))
        self.output = self.root / "patient-sensitive-filename.txt"
        self.output.write_bytes(b"synthetic result\n")
        self.snapshot = {
            "schema_version": 1, "invocation_id": "urn:sha256:" + "a" * 64,
            "state": "FINISHED", "started": "2026-12-03T00:00:00Z",
            "finished": "2026-12-03T00:00:01Z", "publication": None,
            "workflow_sha256": "b" * 64, "runtime_sha256": "c" * 64,
            "runtime_revision": "d" * 64,
            "inputs": [{"sha256": "e" * 64}],
            "outputs": [{"sha256": p.file_digest(self.output)}],
            "runners": [{"name": "runner_1", "sha256": "f" * 64,
                         "image_sha256": "0" * 64, "bundle_sha256": "1" * 64,
                         "kind": "nextflow", "version": "24.10.4"}],
            "parameters": {"step_1": {"threshold": 0.5, "voxel.size": 2.0}},
            "workflow": [{"type": "run_artifact", "plane": "artifact", "state": "done"}],
            "package_version": "0.5.0"}
        self.dest = self.root / "export"

    def export(self, snapshot=None):
        p.export_bundle(copy.deepcopy(snapshot or self.snapshot), self.dest, self.private,
                        "https://site.example/builder")

    def verify(self, **kw):
        kw.setdefault("expected_builder", "https://site.example/builder")
        return p.verify_bundle(self.dest, self.public, **kw)

    def test_roundtrip_graph_types_and_actual_bytes(self):
        self.export()
        self.assertTrue(self.verify(artifacts={"output_001": str(self.output)},
                                   expected_builder="https://site.example/builder"))
        crate = json.loads((self.dest / "ro-crate-metadata.json").read_text())
        graph = {e["@id"]: e for e in crate["@graph"]}
        self.assertEqual(graph["ro-crate-metadata.json"]["about"], {"@id": "./"})
        self.assertEqual(graph["./"]["mainEntity"]["@id"], "urn:sha256:" + "b" * 64)
        self.assertIn("ComputationalWorkflow", graph[graph["./"]["mainEntity"]["@id"]]["@type"])
        self.assertIn({"@id": "#runner_1"},
                      graph[graph["./"]["mainEntity"]["@id"]]["softwareRequirements"])
        self.assertEqual(graph["#runner_1"]["softwareVersion"], "24.10.4")
        self.assertEqual(graph["#runner_1"]["@type"], "SoftwareApplication")
        self.assertEqual({graph[ref["@id"]]["sha256"]
                          for ref in graph["#runner_1"]["subjectOf"]},
                         {"f" * 64, "0" * 64, "1" * 64})
        self.assertIn({"@id": p.WORKFLOW}, graph["./"]["conformsTo"])
        parts = {item["@id"] for item in graph["./"]["hasPart"]}
        self.assertNotIn("#step_1-threshold", parts)
        self.assertNotIn("#step_1-voxel.size", parts)
        self.assertIn({"@id": "#step_1-voxel.size"},
                      graph[self.snapshot["invocation_id"]]["object"])
        all_bytes = b"".join(f.read_bytes() for f in self.dest.iterdir())
        self.assertNotIn(str(self.root).encode(), all_bytes)
        self.assertNotIn(self.output.name.encode(), all_bytes)
        self.assertNotIn(b"PRIVATE KEY", all_bytes)
        for file in self.dest.iterdir():
            self.assertEqual(file.stat().st_mode & 0o777, 0o600)

    def test_wrong_trust_key_and_wrong_builder_fail(self):
        self.export()
        with self.assertRaises(ValueError):
            self.verify(expected_builder="https://evil.example/builder")
        other = Ed25519PrivateKey.generate()
        self.public.write_bytes(other.public_key().public_bytes(serialization.Encoding.PEM,
                               serialization.PublicFormat.SubjectPublicKeyInfo))
        with self.assertRaises(Exception):
            self.verify()

    def test_each_bundle_member_is_bound(self):
        self.export()
        for name in ("provenance.json", "provenance.dsse.json", "run.json", "ro-crate-metadata.json"):
            path = self.dest / name
            data = path.read_bytes()
            try:
                path.write_bytes(data.replace(b"FINISHED", b"PUBLISHED") if b"FINISHED" in data else b"{}")
                with self.assertRaises(Exception, msg=name):
                    self.verify()
            finally:
                path.write_bytes(data)
        (self.dest / "extra.txt").write_text("unexpected")
        with self.assertRaises(ValueError):
            self.verify()

    def test_actual_artifact_tamper_and_unknown_alias_fail(self):
        self.export()
        self.output.write_bytes(b"tampered")
        with self.assertRaises(ValueError):
            self.verify(artifacts={"output_001": str(self.output)})
        with self.assertRaises(ValueError):
            self.verify(artifacts={"output_999": str(self.output)})

    def test_private_keys_and_links_and_overwrite_fail(self):
        self.private.chmod(0o644)
        with self.assertRaises(ValueError):
            self.export()
        self.private.chmod(0o600)
        self.export()
        with self.assertRaises(ValueError):
            self.export()
        link = self.root / "linked-export"
        link.symlink_to(self.dest, target_is_directory=True)
        with self.assertRaises(ValueError):
            p.verify_bundle(link, self.public, "https://site.example/builder")
        os.link(self.output, self.root / "hardlink")
        with self.assertRaises(ValueError):
            self.verify(artifacts={"output_001": str(self.output)})

    def test_sensitive_and_unexpected_metadata_fail(self):
        bad = copy.deepcopy(self.snapshot)
        bad["parameters"]["step_1"]["api_token"] = "secret-marker"
        with self.assertRaises(ValueError):
            self.export(bad)
        bad = copy.deepcopy(self.snapshot)
        bad["inputs"][0]["path"] = "/private/patient"
        with self.assertRaises(ValueError):
            self.export(bad)
        bad = copy.deepcopy(self.snapshot)
        bad["runners"][0]["image_sha256"] = "latest"
        with self.assertRaises(ValueError):
            self.export(bad)
        with self.assertRaises(ValueError):
            p.parse(b'{"a":1,"a":2}')
        with self.assertRaises(ValueError):
            p.parse(b'{"a":NaN}')
        bad = copy.deepcopy(self.snapshot)
        bad["parameters"]["step_1"]["invalid..name"] = 1
        with self.assertRaises(ValueError):
            self.export(bad)

    def test_reads_keep_parent_descriptor_when_path_is_replaced(self):
        # Switch the lexical parent immediately before the final open. Both
        # operations must read the previously opened directory, never the link.
        original_open = os.open
        for reader in (p.read_file, p.file_digest):
            with self.subTest(reader=reader.__name__):
                parent = self.root / reader.__name__
                parent.mkdir()
                (parent / "artifact").write_bytes(b"approved")
                replacement = self.root / (reader.__name__ + "-replacement")
                replacement.mkdir()
                (replacement / "artifact").write_bytes(b"substitution")
                pinned = self.root / (reader.__name__ + "-pinned")
                swapped = False
                def opening(path, flags, *args, **kwargs):
                    nonlocal swapped
                    if path == "artifact" and kwargs.get("dir_fd") is not None and not swapped:
                        swapped = True
                        parent.rename(pinned)
                        parent.symlink_to(replacement, target_is_directory=True)
                    return original_open(path, flags, *args, **kwargs)
                with mock.patch.object(p.os, "open", side_effect=opening):
                    result = reader(parent / "artifact")
                self.assertTrue(swapped)
                self.assertEqual(result, b"approved" if reader is p.read_file else p.sha(b"approved"))

    def test_intermediate_link_inserted_before_open_is_refused(self):
        parent = self.root / "nested"
        parent.mkdir()
        (parent / "artifact").write_bytes(b"approved")
        other = self.root / "other"
        other.mkdir()
        (other / "artifact").write_bytes(b"substitution")
        original_open = os.open
        swapped = False
        def opening(path, flags, *args, **kwargs):
            nonlocal swapped
            if path == "nested" and kwargs.get("dir_fd") is not None and not swapped:
                swapped = True
                parent.rename(self.root / "old-nested")
                parent.symlink_to(other, target_is_directory=True)
            return original_open(path, flags, *args, **kwargs)
        with mock.patch.object(p.os, "open", side_effect=opening):
            with self.assertRaises((ValueError, OSError)):
                p.read_file(parent / "artifact")
        self.assertTrue(swapped)

    def test_destination_created_concurrently_is_never_replaced_or_deleted(self):
        original_mkdir = os.mkdir
        raced = False
        def mkdir(path, mode=0o777, *, dir_fd=None):
            nonlocal raced
            if path == self.dest.name and dir_fd is not None and not raced:
                raced = True
                original_mkdir(path, mode, dir_fd=dir_fd)
            return original_mkdir(path, mode, dir_fd=dir_fd)
        with mock.patch.object(p.os, "mkdir", side_effect=mkdir):
            with self.assertRaisesRegex(ValueError, "new export directory"):
                self.export()
        self.assertTrue(raced)
        self.assertTrue(self.dest.is_dir())
        self.assertEqual(list(self.dest.iterdir()), [])

    def test_write_failure_removes_only_the_new_bundle(self):
        original_open = os.open
        def opening(path, flags, *args, **kwargs):
            if path == "provenance.json" and kwargs.get("dir_fd") is not None and flags & os.O_CREAT:
                raise OSError("synthetic write failure")
            return original_open(path, flags, *args, **kwargs)
        with mock.patch.object(p.os, "open", side_effect=opening):
            with self.assertRaises(OSError):
                self.export()
        self.assertFalse(self.dest.exists())
        self.assertEqual(self.output.read_bytes(), b"synthetic result\n")

    def test_failed_empty_and_publication_runs(self):
        for state in ("FAILED", "CANCELLED", "PUBLISHED"):
            with self.subTest(state=state):
                snap = copy.deepcopy(self.snapshot)
                snap["state"] = state
                snap["outputs"] = []
                snap["parameters"] = []
                snap["publication"] = "9" * 64 if state == "PUBLISHED" else None
                self.dest = self.root / state
                self.export(snap)
                self.assertTrue(self.verify())


if __name__ == "__main__":
    unittest.main()
