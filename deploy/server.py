"""Installed once outside the checkout as the forced SSH command on PythonAnywhere."""
import fcntl
import os
from pathlib import Path
import re
import select
import shutil
import signal
import subprocess
import sys
import tempfile

ROOT = Path.home() / ".gx-deploy"
RELEASES = ROOT / "releases"
CURRENT = ROOT / "current"
WSGI = Path("/var/www/cs411-ningyuanxie_pythonanywhere_com_wsgi.py")
PROJECT = Path.home() / "mysite/academic-dash-app"
ORIGIN = "https://github.com/ningyuan-xie/academic-dash-app.git"


def activate(directory):
    link = ROOT / "next"
    link.unlink(missing_ok=True)
    link.symlink_to(directory)
    link.replace(CURRENT)
    WSGI.touch(exist_ok=True)


def install_dependencies(directory):
    """Install the delta from PythonAnywhere's base packages into this release only."""
    env = directory / ".venv"
    python = env / "bin/python"
    # The base interpreter provides pip. Avoid copying large, already satisfied wheels.
    subprocess.run([sys.executable, "-m", "venv", "--system-site-packages",
                    "--without-pip", env], check=True, timeout=60, stdout=sys.stderr)
    # stdout is reserved for the READY/confirm protocol with the Actions runner.
    print("Installing release requirements", file=sys.stderr)
    subprocess.run([python, "-m", "pip", "--disable-pip-version-check", "install",
                    "--no-input", "--no-cache-dir", "--no-compile", "--progress-bar", "off",
                    "-r", "requirements.txt"], cwd=directory, check=True, timeout=360,
                   stdout=sys.stderr, env=dict(os.environ, PIP_REQUIRE_VIRTUALENV="1",
                                               PIP_USER="0"))
    return python


def stage(sha, directory):
    # Only the current public main branch can be deployed, never an uploaded script.
    subprocess.run(["git", "clone", "--quiet", "--depth=1", "--single-branch",
                    "--branch", "main", ORIGIN, directory], check=True, timeout=90)
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=directory, text=True)
    if head.strip() != sha:
        sys.exit("main has moved. Only the latest revision can be deployed.")
    shutil.rmtree(directory / ".git")
    (directory / ".env").symlink_to(PROJECT / ".env")
    (directory / ".revision").write_text(sha)
    python = install_dependencies(directory)
    subprocess.run([python, "-c",
                    "from app import create_app; "
                    "r = create_app().server.test_client().get('/_dash-layout'); "
                    "assert r.status_code == 200 and r.is_json"],
                   cwd=directory / "app", check=True, timeout=60, stdout=sys.stderr)


def interrupted(signum, frame):
    raise SystemExit("Deployment interrupted")


def main():
    os.umask(0o077)
    match = re.fullmatch(r"deploy ([0-9a-f]{40})", os.getenv("SSH_ORIGINAL_COMMAND", ""))
    if not match:
        sys.exit("Expected deploy followed by a commit SHA")
    sha = match[1]
    with (ROOT / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        previous = CURRENT.resolve(strict=True)
        directory = Path(tempfile.mkdtemp(dir=RELEASES, prefix=sha[:12] + "-"))
        try:
            stage(sha, directory)
        except BaseException:
            shutil.rmtree(directory)
            raise

        for sig in (signal.SIGHUP, signal.SIGTERM):
            signal.signal(sig, interrupted)
        confirmed = False
        try:
            activate(directory)
            print("READY " + sha, flush=True)
            # The external runner must verify the public site before committing.
            if not select.select([sys.stdin], [], [], 360)[0] or sys.stdin.readline().strip() != "confirm " + sha:
                sys.exit("Missing confirmation")
            confirmed = True
        finally:
            if not confirmed:
                activate(previous)
                shutil.rmtree(directory)
                print("Restored previous release", file=sys.stderr)
        for old in RELEASES.iterdir():
            if old not in (previous, directory) and old.is_dir() and not old.is_symlink():
                shutil.rmtree(old)
        print("Verified " + sha, flush=True)


if __name__ == "__main__":
    main()
