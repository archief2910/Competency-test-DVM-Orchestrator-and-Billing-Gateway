#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Summer of Bitcoin 2026 · Nostream · Project 4 competency test
#
# Record a full demo session (typecheck + every --role scenario) to a single
# transcript a reviewer can read top-to-bottom without running anything.
#
# Two modes:
#   (1) asciinema-capable environment -> ./demo-session.cast (binary cast)
#       plus a plain-text mirror at   ./demo-session.txt (via `tee`).
#   (2) Fallback (no asciinema)       -> ./demo-session.txt only, built by
#       running each step through `tee -a` the same way capture-all.sh does.
#
# Either way the .txt file is what reviewers read; the .cast is a bonus for
# anyone who wants to replay the session at real-world speed.
# -----------------------------------------------------------------------------

set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$here"

results_dir="$here/results"
mkdir -p "$results_dir"
transcript="$results_dir/demo-session.txt"
cast="$results_dir/demo-session.cast"

banner() {
  printf '================================================================================\n'
  printf ' SoB 2026 - Nostream - Project 4 competency test - recorded demo session\n'
  printf '================================================================================\n'
  printf ' host       : %s\n' "$(hostname)"
  printf ' os         : %s\n' "$(uname -sr)"
  printf ' node       : %s\n' "$(node --version)"
  printf ' npm        : %s\n' "$(npm --version)"
  printf ' python     : %s\n' "$(python3 --version 2>&1 || python --version 2>&1)"
  printf ' captured   : %s\n' "$(date '+%Y-%m-%d %H:%M:%S %z')"
  printf ' transcript : %s\n' "$transcript"
  printf '================================================================================\n\n'
}

run_all() {
  banner
  local steps=(
    "typecheck    (tsc --noEmit)                                  |npm run typecheck"
    "selftest     (13 pure-function assertions, no child process) |npm run selftest"
    "normal       (spawn Python, exercise all normal ops)         |npm run normal"
    "crash        (Python exits 99; Node surfaces WorkerCrashErr) |npm run crash"
    "timeout      (Python hangs; Node escalates SIGTERM)          |npm run timeout"
    "oversize     (Python emits > cap; Node trips OutputCapError) |npm run oversize"
    "concurrent   (4 workers, 12 requests, round-robin)           |npm run concurrent"
    "invalid-reply(Python emits non-JSON bytes; Node FrameError)  |npm run invalid-reply"
  )
  local n=${#steps[@]}
  local i=0
  for entry in "${steps[@]}"; do
    i=$((i + 1))
    local label="${entry%%|*}"
    local cmd="${entry#*|}"
    printf '>>> [%d/%d] %s\n' "$i" "$n" "$label"
    # shellcheck disable=SC2086
    $cmd
    printf '\n'
  done
  printf '================================================================================\n'
  printf ' DEMO SESSION COMPLETE - all %d phases exited 0.\n' "$n"
  printf '================================================================================\n'
}

if command -v asciinema >/dev/null 2>&1; then
  # Record the cast AND pipe through tee so we always have a plain-text log too.
  printf '[record] asciinema detected -> %s (cast) and %s (text mirror)\n' "$cast" "$transcript"
  asciinema rec --overwrite --command "bash -c \"$(declare -f banner run_all); banner; run_all\"" "$cast" \
    | tee "$transcript"
else
  printf '[record] asciinema not found -> writing plain transcript only: %s\n' "$transcript"
  run_all 2>&1 | tee "$transcript"
fi

printf '\nrecorded to: %s  (%s bytes)\n' "$transcript" "$(wc -c < "$transcript")"
