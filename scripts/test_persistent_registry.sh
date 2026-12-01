#!/usr/bin/env bash
set -euo pipefail

PYTHON="${PYTHON:-python}"

"$PYTHON" -m unittest discover -s tests \
    -p "test_persistence.py" -v

"$PYTHON" -m unittest discover -s tests \
    -p "test_registry_persistence.py" -v

"$PYTHON" -m unittest discover -s tests \
    -p "test_registry_durability.py" -v