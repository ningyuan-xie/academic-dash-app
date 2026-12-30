"""Stable PythonAnywhere entry point. Resolve one release for the worker's lifetime."""
from pathlib import Path
import sys

release = (Path.home() / ".gx-deploy/current").resolve(strict=True)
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
