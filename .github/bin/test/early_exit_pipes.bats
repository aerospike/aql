#!/usr/bin/env bats
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# grep -q and head can exit before they have read all their input. A printf or
# echo that is still writing to them then fails, and pipefail makes that the
# result of the pipe, now and then. A here-string has no such writer:
# grep -q x <<<"$text"

# The lines, as file:line:text, that pipe a printf or an echo into one of the two.
early_exit_pipes() {
  grep -rnE '(printf|echo) [^|]*\| *(grep +(-[a-zA-Z]+ +)*-[a-zA-Z]*q|head( |$))' "$@"
}

@test "no script or workflow pipes text into grep -q or head" {
  cd "$BATS_TEST_DIRNAME/../../.."
  run early_exit_pipes --include='*.sh' --include='*.yml' .github docker pkg
  echo "$output"
  [ "$status" -eq 1 ]
}

@test "the search finds such a line" {
  local line
  while IFS= read -r line; do
    echo "$line" >"$BATS_TEST_TMPDIR/script.sh"
    run early_exit_pipes "$BATS_TEST_TMPDIR/script.sh"
    echo "$line -> $output"
    [ "$status" -eq 0 ]
  done <<'LINES'
printf '%s\n' "$x" | grep -q y
if ! printf '%s' "$x" | grep -qE '^y$'; then
echo "$x" | grep -i -q y
printf '%s\n' "$x" | head -20 >&2
LINES
}
