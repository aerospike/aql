#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Package and OpenSSL checks shared by test_execute.bats and test_execute.sh, so
# the two cannot drift.

# deb or rpm, by the package manager that installed aerospike-aql; nothing for
# an aql installed another way.
installed_with() {
	if command -v dpkg-query >/dev/null && dpkg-query -W aerospike-aql >/dev/null 2>&1; then
		echo deb
	elif command -v rpm >/dev/null && rpm -q aerospike-aql >/dev/null 2>&1; then
		echo rpm
	fi
}

# "<soname> <path>" for each libssl and libcrypto the installed aql loads.
loaded_openssl() {
	ldd "$(readlink -f "$(command -v aql)")" | awk '$1 ~ /^lib(ssl|crypto)\.so/ { print $1, $3 }'
}

# The package that owns a file, or nothing when no package does. The query
# fails for a file no package owns; that isn't an error here, so that under
# errexit the caller still gets to report the file with its own message. rpm
# prints "file ... is not owned by any package" on stdout, so its output is
# kept only when it succeeds.
owning_package() {
	local file owner
	file="$(readlink -f "$1")"
	case "$(installed_with)" in
		deb)
			owner="$(dpkg-query -S "$file" 2>/dev/null)" || true
			[ -z "$owner" ] || cut -d: -f1 <<< "$owner"
			;;
		rpm)
			owner="$(rpm -qf --qf '%{NAME}\n' "$file" 2>/dev/null)" || owner=""
			[ -z "$owner" ] || echo "$owner"
			;;
	esac
}

# The names of the packages aerospike-aql depends on, one a line. A deb's
# alternatives, as in "libssl3 | libssl3t64", are each listed.
declared_dependencies() {
	# shellcheck disable=SC2020 # each of , and | ends a name
	case "$(installed_with)" in
		deb) dpkg-query -W -f='${Depends}' aerospike-aql | tr ',|' '\n\n' | sed -E 's/\(.*\)//; s/^ +//; s/ +$//' ;;
		rpm) rpm -q --requires aerospike-aql | awk '{ print $1 }' ;;
	esac
}
