#!/usr/bin/env bash
# Run from the repository root with the project's Python environment active.
set -euo pipefail
cd "$(dirname "$0")/.."
user=$(python -c 'from dotenv import dotenv_values; print(dotenv_values(".env")["DB_USER"])')
[[ "$user" =~ ^[A-Za-z0-9_]+$ ]] || { echo 'Check DB_USER in .env' >&2; exit 1; }
target="$user@ssh.pythonanywhere.com"
workdir=$(mktemp -d /tmp/gradxplorer.XXXXXXXX)
socket="$workdir/ssh"
cleanup() {
    ssh -S "$socket" -O exit "$target" 2>/dev/null || true
    rmdir "$workdir" || true
}
trap cleanup EXIT
ssh -fN -M -S "$socket" -o ExitOnForwardFailure=yes \
    -L "127.0.0.1:3307:$user.mysql.pythonanywhere-services.com:3306" "$target"
# Read only the MySQL password via the authenticated session. Never print or save it.
DB_PASSWORD=$(ssh -T -S "$socket" "$target" 'python3 -' <<'PY'
import configparser
from pathlib import Path
config = configparser.RawConfigParser()
config.read(Path.home() / ".my.cnf")
print(config.get("client", "password").strip('"').strip("'"))
PY
)
[[ -n "$DB_PASSWORD" && "$DB_PASSWORD" != *$'\n'* ]] || exit 1
export DB_PASSWORD DB_HOST=127.0.0.1 DB_PORT=3307 DB_USER="$user" DB_NAME="$user\$academicworldmini"
cd app
python -c 'from app import create_app; create_app().run(host="127.0.0.1", port=8050, debug=False)'
