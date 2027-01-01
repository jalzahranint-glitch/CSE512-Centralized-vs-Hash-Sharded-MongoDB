#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

if [ -f .venv/bin/activate ]; then
    source .venv/bin/activate
fi

echo "=== Dependency Check ==="
python -m pip check

echo "=== Automated Quality Tests ==="
python -m unittest discover -s tests -v

echo "=== MongoDB Integration Tests ==="
python verification/q1_verify_results.py

python verification/verify_all_queries.py

echo "=== ALL CHECKS PASSED ==="
