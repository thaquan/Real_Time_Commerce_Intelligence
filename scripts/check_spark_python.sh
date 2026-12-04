#!/bin/sh
set -eu
cd /workspace
export PYTHONDONTWRITEBYTECODE=1
target=$(mktemp -d)
trap 'rm -rf "$target"' EXIT
python3 --version
python3 -m pip install --disable-pip-version-check --target "$target" -r requirements-dev.txt
export PYTHONPATH="$target:/workspace/src"
export RUFF_NO_CACHE=true
python3 -m ruff check src tests scripts
python3 -m ruff format --check src tests scripts
python3 -m pytest -q -p no:cacheprovider
