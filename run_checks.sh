#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q envoy_outlier_ejection_validator tests run_validator.py
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 run_validator.py acceptance
python3 run_validator.py pressure
python3 run_validator.py demo

echo "All Envoy outlier ejection validator checks passed."
