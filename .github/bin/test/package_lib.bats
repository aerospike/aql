#!/usr/bin/env bats
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Tests for package_lib.sh's owning_package on a deb host. dpkg-query and readlink
# are stubs, so these need no package and run on every push. test_execute.bats
# runs the real thing after an install.

setup() {
  load "$BATS_TEST_DIRNAME/package_lib.sh"
  STUBS="$BATS_TEST_TMPDIR/stubs"
  mkdir -p "$STUBS"

  # aerospike-aql is installed. $OWNED has the path that dpkg knows.
  cat >"$STUBS/dpkg-query" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  -W) exit 0 ;;
  -S) [[ "$2" == "$OWNED" ]] && echo "libtinfo6:arm64: $2" ;;
esac
STUB
  # As if /lib were a link to /usr/lib, and the library a link to its full version.
  cat >"$STUBS/readlink" <<'STUB'
#!/usr/bin/env bash
echo "/usr/lib/${2##*/}.4"
STUB
  chmod +x "$STUBS"/*
  PATH="$STUBS:$PATH"
}

@test "a library that dpkg has under /usr/lib has an owner" {
  OWNED=/usr/lib/libtinfo.so.6.4 run owning_package /lib/libtinfo.so.6
  [ "$status" -eq 0 ]
  [ "$output" = libtinfo6 ]
}

@test "a library that dpkg has under /lib has an owner" {
  OWNED=/lib/libtinfo.so.6.4 run owning_package /lib/libtinfo.so.6
  [ "$status" -eq 0 ]
  [ "$output" = libtinfo6 ]
}

@test "a library that no package has gives nothing, and doesn't stop the caller" {
  # not run, which turns errexit off
  local owner
  export OWNED=/usr/lib/other.so
  owner="$(set -e; owning_package /lib/libtinfo.so.6)"
  [ -z "$owner" ]
}
