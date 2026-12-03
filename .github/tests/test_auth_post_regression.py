"""Ownership checks for the local regression runner; no S3 server is needed."""

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location("auth_post_regression", Path(__file__).with_name("auth_post_regression.py"))
REGRESSION = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(REGRESSION)


class OwnershipTests(unittest.TestCase):
    def setUp(self):
        temporary_root = REGRESSION.ROOT / "tmp"
        temporary_root.mkdir(exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(prefix="auth-post-owner-", dir=temporary_root)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.work = self.root / "work"
        self.directory = self.work / "run-test"
        self.directory.mkdir(parents=True)
        self.marker = self.directory / "owner.json"
        REGRESSION.write_owner(self.marker)
        self.binary = self.root / "waiting-server"
        self.binary.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(30)\n")
        self.binary.chmod(0o700)

    def dead_pid(self):
        process = subprocess.Popen([sys.executable, "-c", "pass"])
        process.wait(timeout=5)
        return process.pid

    def test_server_pid_is_published_before_first_readiness_request(self):
        def ready(server, *_args, **_kwargs):
            owner = json.loads(self.marker.read_text())
            self.assertEqual(owner["server"], server.process.pid)
            self.assertNotIn("server_starting", owner)
            return 200, b""

        with mock.patch.object(REGRESSION.Server, "request", autospec=True, side_effect=ready):
            with REGRESSION.Server(self.binary, self.directory / "server", self.marker) as server:
                self.assertIsNone(server.process.poll())
        self.assertNotIn("server", json.loads(self.marker.read_text()))

    def test_dead_runner_does_not_allow_deleting_live_server(self):
        dead_runner = self.dead_pid()
        with mock.patch.object(REGRESSION.Server, "request", return_value=(200, b"")):
            with REGRESSION.Server(self.binary, self.directory / "server", self.marker) as server:
                owner = json.loads(self.marker.read_text())
                owner["runner"] = dead_runner
                self.marker.write_text(json.dumps(owner))
                sentinel = self.directory / "keep-data"
                sentinel.write_bytes(b"still-owned")
                with mock.patch.object(REGRESSION, "WORK", self.work):
                    with self.assertRaisesRegex(AssertionError, "still running"):
                        REGRESSION.remove_stale_runs()
                self.assertEqual(sentinel.read_bytes(), b"still-owned")
                self.assertIsNone(server.process.poll())

    def test_interrupted_spawn_without_recorded_pid_keeps_the_directory(self):
        REGRESSION.write_owner(self.marker, starting=True)
        owner = json.loads(self.marker.read_text())
        owner["runner"] = self.dead_pid()
        self.marker.write_text(json.dumps(owner))
        with mock.patch.object(REGRESSION, "WORK", self.work):
            with self.assertRaisesRegex(AssertionError, "during server startup"):
                REGRESSION.remove_stale_runs()
        self.assertTrue(self.directory.is_dir())


if __name__ == "__main__":
    unittest.main()
