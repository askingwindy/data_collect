#!/bin/sh
set -eu
project_root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
for python_bin in "${VIRTUAL_ENV:+$VIRTUAL_ENV/bin/python}" "$project_root/.venv/bin/python" "$project_root/../.venv/bin/python"; do
    if [ -x "$python_bin" ]; then
        cd "$project_root"
        exec "$python_bin" -m scripts.role status "$@"
    fi
done
echo 'Activate a virtual environment or create .venv in the project or its parent.' >&2
exit 1
