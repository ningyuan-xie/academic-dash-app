#!/usr/bin/env bash
# Match this checkout's launcher sessions, never arbitrary listeners on shared ports.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd -P)
found=false
for dir in /tmp/gradxplorer.????????; do
    [[ -d "$dir" && -O "$dir" && ! -L "$dir" && -f "$dir/session" ]] || continue
    { read -r repo && read -r target && read -r launcher; } < "$dir/session" || continue
    [[ "$repo" == "$root" && "$target" =~ ^[a-zA-Z0-9_]+@ssh\.pythonanywhere\.com$ ]] || continue
    [[ "$launcher" =~ ^[1-9][0-9]*$ ]] || continue
    found=true
    if [[ -s "$dir/app.pid" ]]; then
        read -r pid < "$dir/app.pid"
        [[ "$pid" =~ ^[1-9][0-9]*$ ]] || exit 1
        # The random session path in argv guards against PID reuse.
        if [[ "$(ps -ww -p "$pid" -o command= || true)" == *" $dir/app.pid" ]]; then
            kill -INT "$pid"
            for ((i=0; i<100; i++)); do
                kill -0 "$pid" 2>/dev/null || break
                sleep 0.1
            done
            if kill -0 "$pid" 2>/dev/null; then
                echo "GradXplorer is still shutting down. Retry shortly." >&2
                exit 1
            fi
        fi
    fi
    # Normally the launcher's EXIT trap closes the tunnel. Allow it to finish.
    for ((i=0; i<30; i++)); do
        [[ -d "$dir" ]] && kill -0 "$launcher" 2>/dev/null || break
        sleep 0.1
    done
    if [[ -d "$dir" ]] && kill -0 "$launcher" 2>/dev/null; then
        echo "Launcher still active. Finish SSH login or press Ctrl+C in its Terminal." >&2
        exit 1
    fi
    # Recover a tunnel left behind if the launcher itself was interrupted.
    if [[ -S "$dir/ssh" ]]; then
        ssh -S "$dir/ssh" -O exit "$target"
    fi
    if [[ -d "$dir" ]]; then
        rm -f "$dir/app.pid" "$dir/session"
        rmdir "$dir"
    fi
done
if "$found"; then
    echo "GradXplorer and its SSH tunnel stopped."
else
    echo "No GradXplorer launcher session found for this checkout."
fi
