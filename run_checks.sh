#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

PYTHON_BIN="${PYTHON:-python3}"

echo "== compileall =="
"$PYTHON_BIN" -m compileall -q vpa_validator tests

echo "== unittest =="
"$PYTHON_BIN" -m unittest discover -s tests -v

echo "== deterministic acceptance =="
"$PYTHON_BIN" -m vpa_validator acceptance \
  --seed 81725 \
  --json artifacts/acceptance-report.json \
  --trace artifacts/trace.jsonl

echo "ALL_CHECKS_PASSED"
