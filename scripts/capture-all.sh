#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Summer of Bitcoin 2026 · Nostream · Project 4 competency test
#
# Run every --role scenario in sequence and capture each run into
# results/<role>-run.txt so reviewers have reproducible evidence files.
#
# This is the bash port of scripts/capture-all.ps1. Runs on Linux, macOS,
# and Windows-under-WSL.
# -----------------------------------------------------------------------------

set -euo pipefail

# cd to the repo root (one above scripts/)
here="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$here"

results_dir="$here/results"
mkdir -p "$results_dir"

roles=(selftest normal crash timeout oversize concurrent invalid-reply)

for role in "${roles[@]}"; do
  out="$results_dir/$role-run.txt"
  echo "[capture] role=$role  ->  results/$role-run.txt"

  {
    printf '================================================================================\n'
    printf ' SoB 2026 - Nostream - Project 4 competency test - role=%s\n' "$role"
    printf '================================================================================\n'
    printf ' host      : %s\n' "$(hostname)"
    printf ' os        : %s\n' "$(uname -sr)"
    printf ' node      : %s\n' "$(node --version)"
    printf ' python    : %s\n' "$(python3 --version 2>&1 || python --version 2>&1)"
    printf ' captured  : %s\n' "$(date '+%Y-%m-%d %H:%M:%S %z')"
    printf ' cmd       : npx tsx poc-dvm-ipc.ts --role=%s\n' "$role"
    printf -- '--------------------------------------------------------------------------------\n\n'
  } > "$out"

  # Tee the scenario's combined stdout+stderr so the capture shows exactly what
  # a reviewer would see running it interactively. `|| true` keeps the loop
  # going past a scenario that intentionally exits non-zero.
  npx tsx poc-dvm-ipc.ts "--role=$role" 2>&1 | tee -a "$out" || true
  echo "[capture] exit code: ${PIPESTATUS[0]}"
  echo
done

echo '================================================================================'
echo ' All scenarios captured under results/:'
for f in "$results_dir"/*-run.txt; do
  printf '  %-30s  %8d B\n' "$(basename "$f")" "$(wc -c < "$f")"
done
echo '================================================================================'
