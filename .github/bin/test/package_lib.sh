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

# "<soname> <path>" for each library the installed aql needs, except the C
# library's and libgcc's, which every host has. ldd also lists what those libraries
# need themselves, such as the libzstd that Debian 13's libcrypto loads, and their
# own packages declare that. So keep those that the loader says aql needs.
loaded_libraries() {
	local bin needed
	bin="$(readlink -f "$(command -v aql)")"
	needed="$(LD_DEBUG=files "$bin" --version 2>&1 >/dev/null |
		awk -v bin="$bin" 'index($0, "needed by " bin " ") { sub(/.*file=/, ""); print $1 }')"
	ldd "$bin" | awk '$2 == "=>" && $1 !~ /^lib(c|m|dl|rt|pthread|gcc_s)\.so/ { print $1, $3 }' |
		grep -F "$needed"
}

# The same for libssl and libcrypto only.
loaded_openssl() {
	loaded_libraries | awk '$1 ~ /^lib(ssl|crypto)\.so/'
}

# The package that owns a file, or nothing when no package does. The query
# fails for a file no package owns; that isn't an error here, so that under
# errexit the caller still gets to report the file with its own message. rpm
# prints "file ... is not owned by any package" on stdout, so its output is
# kept only when it succeeds.
# On Debian 12 and Ubuntu 22.04, /lib is a link to /usr/lib, and dpkg has the
# files of some packages, such as libtinfo6 and zlib1g, under /lib.
owning_package() {
	local file owner
	file="$(readlink -f "$1")"
	case "$(installed_with)" in
		deb)
			owner="$(dpkg-query -S "$file" 2>/dev/null)" || true
			[ -n "$owner" ] || owner="$(dpkg-query -S "${file#/usr}" 2>/dev/null)" || true
			[ -z "$owner" ] || cut -d: -f1 <<< "$owner"
			;;
		rpm)
			owner="$(rpm -qf --qf '%{NAME}\n' "$file" 2>/dev/null)" || owner=""
			[ -z "$owner" ] || echo "$owner"
			;;
	esac
}

# The names of the packages aerospike-aql depends on, one a line. A deb's
# alternatives, as in "libssl3 | libssl3t64", are each listed. For an rpm these
# are the installed packages that provide what it requires: on el10, zlib-ng-compat
# provides zlib.
declared_dependencies() {
	# shellcheck disable=SC2020 # each of , and | ends a name
	case "$(installed_with)" in
		deb) dpkg-query -W -f='${Depends}' aerospike-aql | tr ',|' '\n\n' | sed -E 's/\(.*\)//; s/^ +//; s/ +$//' ;;
		rpm) rpm -q --requires aerospike-aql | awk '!/^(rpmlib|config)\(/ && !/^\// { print $1 }' |
			while read -r name; do rpm -q --whatprovides --qf '%{NAME}\n' "$name"; done ;;
	esac
}
