"""Run on the Actions runner. Server rolls back unless this session confirms."""
import os
from pathlib import Path
import subprocess
import tempfile

from verify import verify


def publish(sha):
    with tempfile.TemporaryDirectory() as tmp:
        key = Path(tmp) / "deploy_key"
        key.write_text(os.environ.pop("DEPLOY_KEY").rstrip() + "\n")
        key.chmod(0o600)
        command = [
            "ssh", "-T", "-F", "/dev/null", "-i", str(key),
            "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes",
            "-o", "ConnectTimeout=20", "-o", "ServerAliveInterval=15",
            "-o", "StrictHostKeyChecking=yes", "-o", "UserKnownHostsFile=deploy/known_hosts",
            "ningyuanxie@ssh.pythonanywhere.com", "deploy", sha,
        ]
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              text=True) as session:
            ready = session.stdout.readline().strip()
            if ready != "READY " + sha:
                raise RuntimeError("PythonAnywhere did not stage this revision")
            # On failure the context manager closes stdin without confirmation.
            verify(sha)
            session.stdin.write("confirm " + sha + "\n")
            session.stdin.flush()
            result = session.stdout.readline().strip()
            if session.wait(timeout=30) or result != "Verified " + sha:
                raise RuntimeError("PythonAnywhere did not acknowledge the release")
            print(result)


if __name__ == "__main__":
    publish(os.environ["GITHUB_SHA"])
