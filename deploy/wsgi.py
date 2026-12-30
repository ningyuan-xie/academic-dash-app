"""Stable PythonAnywhere entry point. Resolve one release for the worker's lifetime."""
from pathlib import Path
import site
import sys

release = (Path.home() / ".gx-deploy/current").resolve(strict=True)
# WSGI embeds Python. Give this release's packages precedence over shared ones.
packages = release / ".venv/lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
if packages.is_dir():
    sys.path.insert(0, str(packages))
    site.addsitedir(str(packages))
sys.path[:0] = [str(release), str(release / "app")]
from dotenv import load_dotenv
load_dotenv(release / ".env")
from app.app import create_app

application = create_app().server
marker = release / ".revision"
revision = marker.read_text().strip() if marker.exists() else "original"


@application.after_request
def identify_release(response):
    response.headers["X-GradXplorer-Revision"] = revision
    return response
