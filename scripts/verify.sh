#!/usr/bin/env bash
set -euo pipefail

echo "=== cargo fmt --check ==="
cargo fmt --check

echo "=== cargo clippy ==="
cargo clippy --all-targets -- -D warnings

echo "=== cargo test ==="
cargo test

echo "=== Z3 SMT-LIB2 proofs ==="
if ! command -v z3 >/dev/null 2>&1; then
  echo "ERROR: z3 is not installed in PATH" >&2
  exit 1
fi
for f in proofs/*.smt2; do
  echo "--- $f ---"
  out="$(z3 -T:15 "$f")"
  echo "$out"
  if echo "$out" | grep -qvE '^unsat$'; then
    echo "FAIL: expected only 'unsat' from $f" >&2
    exit 1
  fi
done

echo "=== ALL CHECKS PASSED ==="
