"""Exercise the release switch without SSH, production files or external traffic."""
from io import StringIO
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from deploy import server


class DependencyTests(unittest.TestCase):
    @patch("deploy.server.subprocess.run")
    def test_pip_targets_candidate_environment(self, run):
        directory = Path("/test/release")
        python = server.install_dependencies(directory)
        create, install = run.call_args_list
        self.assertEqual(create.args[0][-1], directory / ".venv")
        self.assertEqual(python, directory / ".venv/bin/python")
        self.assertEqual(install.args[0][:3], [python, "-m", "pip"])
        self.assertEqual(install.args[0][-2:], ["-r", "requirements.txt"])
        self.assertNotIn("--dry-run", install.args[0])
        self.assertTrue(install.kwargs["check"])
        self.assertEqual(install.kwargs["cwd"], directory)
        self.assertEqual(install.kwargs["env"]["PIP_REQUIRE_VIRTUALENV"], "1")

    @patch("deploy.server.subprocess.run")
    def test_install_failure_propagates(self, run):
        run.side_effect = [None, subprocess.CalledProcessError(1, "pip")]
        with self.assertRaises(subprocess.CalledProcessError):
            server.install_dependencies(Path("/test/release"))


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        self.previous = root / "original"
        self.previous.mkdir()
        self.current = root / "current"
        self.current.symlink_to(self.previous)
        releases = root / "releases"
        releases.mkdir()
        self.wsgi = root / "wsgi.py"
        self.sha = "a" * 40
        for context in (
            patch.multiple(server, ROOT=root, RELEASES=releases, CURRENT=self.current,
                           WSGI=self.wsgi),
            patch.dict("os.environ", SSH_ORIGINAL_COMMAND="deploy " + self.sha),
            patch("deploy.server.signal.signal"),
            patch("sys.stdout", new_callable=StringIO),
        ):
            context.start()
            self.addCleanup(context.stop)
        stage = patch("deploy.server.stage")
        self.stage = stage.start()
        self.addCleanup(stage.stop)

    def test_failed_staging_keeps_previous_release(self):
        self.stage.side_effect = RuntimeError("failed preflight")
        with self.assertRaises(RuntimeError):
            server.main()
        self.assertEqual(self.current.resolve(), self.previous)
        self.assertFalse(self.wsgi.exists())

    def test_missing_or_invalid_confirmation_rolls_back(self):
        for data in ("", "confirm other"):
            with patch("deploy.server.select.select", return_value=([1], [], [])), \
                 patch("sys.stdin", StringIO(data)), self.assertRaises(SystemExit):
                server.main()
            self.assertEqual(self.current.resolve(), self.previous)
            self.assertTrue(self.wsgi.exists())

    def test_timeout_rolls_back(self):
        with patch("deploy.server.select.select", return_value=([], [], [])), self.assertRaises(SystemExit):
            server.main()
        self.assertEqual(self.current.resolve(), self.previous)

    def test_exact_confirmation_keeps_candidate(self):
        with patch("deploy.server.select.select", return_value=([1], [], [])), \
             patch("sys.stdin", StringIO("confirm " + self.sha + "\n")):
            server.main()
        self.assertEqual(self.current.resolve(), self.stage.call_args.args[1])
        self.assertTrue(self.previous.is_dir())
