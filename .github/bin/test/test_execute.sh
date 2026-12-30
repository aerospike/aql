#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Same post-install checks as test_execute.bats, for hosts without bats.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
# shellcheck source=.github/bin/test/version_lib.sh
. "$SCRIPT_DIR/version_lib.sh"
# shellcheck source=.github/bin/test/package_lib.sh
. "$SCRIPT_DIR/package_lib.sh"

expected="$(expected_version "$REPO_ROOT/VERSION")"

aql --help >/dev/null
out="$(aql --version 2>&1)"
assert_version_output "$out" "$expected"
echo "aql reports $(expected_version_lines "$expected" | tr '\n' ' ')(from $expected)"

if [ -z "$(installed_with)" ]; then
	exit 0
fi

declared="$(declared_dependencies)"
loaded="$(loaded_libraries)"
for lib in libssl libcrypto; do
	if ! grep -q "^$lib\.so" <<< "$loaded"; then
		echo "error: aql does not load $lib from the host" >&2
		exit 1
	fi
done
while read -r lib path; do
	owner="$(owning_package "$path")"
	if [ -z "$owner" ] || [ "$owner" = aerospike-aql ]; then
		echo "error: aql loads $lib from $path, which no host package provides" >&2
		exit 1
	fi
	if ! grep -qxF "$owner" <<< "$declared"; then
		echo "error: aql loads $lib from $owner, but the package declares: $(tr '\n' ' ' <<< "$declared")" >&2
		exit 1
	fi
	echo "aql loads $lib from $owner, which the package declares"
done <<< "$loaded"
