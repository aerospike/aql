#!/usr/bin/env bats
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Tests for check_upstream.sh, which fails when a library built into aql has a
# version that isn't in its table. git is a stub that answers from the table, so
# these need no network. check-upstream.yml asks the real repositories.

setup() {
  CHECK_UPSTREAM="$(cd "$BATS_TEST_DIRNAME/.." && pwd)/check_upstream.sh"
  STUBS="$BATS_TEST_TMPDIR/stubs"
  export REFS="$BATS_TEST_TMPDIR/refs" TRIES="$BATS_TEST_TMPDIR/tries"
  mkdir -p "$STUBS" "$REFS"

  # What each repository has is in a file named for the last part of its URL. Without
  # the file, the repository can't be read.
  cat >"$STUBS/git" <<'STUB'
#!/usr/bin/env bash
for arg; do case "$arg" in https://*) name="${arg##*/}" ;; esac; done
echo "$name" >>"$TRIES"
if [[ ! -e "$REFS/$name" ]]; then
  echo "fatal: unable to access '$name'" >&2
  exit 128
fi
cat "$REFS/$name"
STUB
  # The wait between two tries
  printf '#!/usr/bin/env bash\n' >"$STUBS/sleep"
  chmod +x "$STUBS"/*
  PATH="$STUBS:$PATH"

  # Every repository has the version in the table, and an older one.
  local _ repository pattern known
  while read -r _ repository pattern known; do
    if [[ "$pattern" == HEAD ]]; then
      printf '%s\tHEAD\n' "$known"
    else
      tag "$known"
      tag "${known%[0-9]*}0"
    fi >"$REFS/${repository##*/}"
  done < <(sed -n "/^LIBRARIES='/,/^'/p" "$CHECK_UPSTREAM" | grep https://)
}

tag() { printf '%040d\trefs/tags/%s\n' 0 "$1"; }

@test "the versions in the table pass" {
  run "$CHECK_UPSTREAM"
  echo "$output"
  [ "$status" -eq 0 ]
  [ "$(grep -c "nothing newer than" <<<"$output")" -eq "$(find "$REFS" -type f | wc -l)" ]
}

@test "a newer release fails, by name, and the other libraries are still checked" {
  tag 99.10.0 >>"$REFS/libyaml"
  tag 99.9.0 >>"$REFS/libyaml"
  run "$CHECK_UPSTREAM"
  echo "$output"
  [ "$status" -eq 1 ]
  [[ "$output" == *"::error::libyaml: "*" now has 99.10.0; the newest known was "* ]]
  [ "$(grep -c "::error::" <<<"$output")" -eq 1 ]
  [[ "$output" == *"readline: nothing newer than"* ]]
}

@test "a tag that isn't a release is passed over" {
  tag 99.0.0-rc1 >>"$REFS/libyaml"
  tag dist-99.0.0 >>"$REFS/libyaml"
  run "$CHECK_UPSTREAM"
  [ "$status" -eq 0 ]
}

@test "a new commit in a library without releases fails" {
  printf '%040d\tHEAD\n' 1 >"$REFS/tomlc99"
  run "$CHECK_UPSTREAM"
  echo "$output"
  [ "$status" -eq 1 ]
  [[ "$output" == *"::error::tomlc99: "* ]]
  [ "$(grep -c "::error::" <<<"$output")" -eq 1 ]
}

@test "a repository that can't be read fails after three tries" {
  rm "$REFS/libyaml" "$REFS/tomlc99"
  run "$CHECK_UPSTREAM"
  echo "$output"
  [ "$status" -eq 1 ]
  [[ "$output" == *"::error::libyaml: can't read the versions in "* ]]
  [[ "$output" == *"::error::tomlc99: can't read the versions in "* ]]
  [ "$(grep -c "::error::" <<<"$output")" -eq 2 ]
  [ "$(grep -cx libyaml "$TRIES")" -eq 3 ]
}

@test "a repository without any release fails" {
  : >"$REFS/libyaml"
  run "$CHECK_UPSTREAM"
  [ "$status" -eq 1 ]
  [[ "$output" == *"::error::libyaml: can't read the versions in "* ]]
}
