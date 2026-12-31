#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

set -xeuo pipefail

function assert_dynamic_deps() {
	local allowed="libc.so.6 libm.so.6 libpthread.so.0 libdl.so.2 librt.so.1
		libgcc_s.so.1 libz.so.1 libtinfo.so.6 ld-linux-x86-64.so.2 ld-linux-aarch64.so.1"
	if [ "$ENV_DISTRO" = "el8" ]; then
		allowed+=" libssl.so.1.1 libcrypto.so.1.1"
	else
		allowed+=" libssl.so.3 libcrypto.so.3"
	fi
	# shellcheck disable=SC2086 # one name a line
	allowed=$(printf '%s\n' $allowed)

	local lib fail=0
	local bin
	bin="target/$(uname -s)-$(uname -m)/bin/aql"
	local needed
	needed=$(readelf -d "$bin" | awk '/\(NEEDED\)/ { gsub(/[][]/, "", $NF); print $NF }')
	echo "aql DT_NEEDED: ${needed//$'\n'/ }"
	for lib in $needed; do
		# Not from a pipe: grep -q exits at the match, and under pipefail a printf it cut short would fail the check.
		if ! grep -qxF "$lib" <<<"$allowed"; then
			echo "aql has unexpected dynamic dependency $lib; link it statically or add it to the allowlist and the package depends" >&2
			fail=1
		fi
	done
	return $fail
}

# Fails unless aql loads the host's OpenSSL, any release of it that the packages'
# dependencies accept.
function assert_system_openssl() {
	local bin
	bin="target/$(uname -s)-$(uname -m)/bin/aql"
	local lib fail=0
	local needed
	needed=$(readelf -d "$bin" | awk '/\(NEEDED\)/ { gsub(/[][]/, "", $NF); print $NF }')
	for lib in libssl libcrypto; do
		if ! grep -q "^$lib\.so" <<< "$needed"; then
			echo "aql does not link $lib dynamically; it must load the host's OpenSSL" >&2
			fail=1
		fi
	done

	# awk rather than grep: on el8, OpenSSL 1.1.1 has no OPENSSL_3 symbol, and a
	# grep that matches nothing would end the build under pipefail.
	local above_floor
	above_floor=$(readelf --dyn-syms -W "$bin" |
		awk 'match($0, /OPENSSL_3\.[0-9]+/) { v = substr($0, RSTART, RLENGTH); if (v != "OPENSSL_3.0") print v }' |
		sort -u | tr '\n' ' ')
	if [ -n "$above_floor" ]; then
		echo "aql needs OpenSSL symbols above 3.0 ($above_floor), but its packages accept any OpenSSL 3. Build against OpenSSL 3.0, or declare the minimum in pkg/Makefile and raise the floor here" >&2
		fail=1
	fi

	if [ "$fail" -eq 0 ]; then
		echo "assert_system_openssl: aql loads the host's OpenSSL"
	fi
	return $fail
}

# Prints the static libraries whose code is in aql and that were built here, one a
# line: those in the linker's map, and the three that the C client's build copies
# into libaerospike.a. The distro's and the compiler's own aren't ours to harden.
function static_libraries() {
	local map="$1" platform="$2"
	local client=modules/c-client
	{
		# "path/libx.a(member.o)" starts a line in the list of members that opens the map.
		# On Ubuntu a list of shared libraries follows, with such names later in its lines.
		awk '/^Archive member included/ { list = 1; next }
			/^(Discarded input sections|Memory Configuration|There are no discarded)/ { exit }
			list && /^[^ \t]+\.a\(/ { sub(/\(.*/, ""); print }' "$map"
		echo "$client/modules/common/target/$platform/lib/libaerospike-common.a"
		echo "$client/modules/mod-lua/target/$platform/lib/libmod_lua.a"
		echo "$client/modules/lua/liblua.a"
	} | # gcc may name a library in /usr/lib64 by way of its own directory: resolve each "dir/.."
		sed -E -e ':up' -e 's#/[^/]*[^/.]/\.\./#/#' -e 't up' -e 's#^\./##' |
		grep -vE '/[a-z0-9_]+-linux-gnu/|/lib/gcc/|/libc_nonshared\.a$' | sort -u
}

# Fails unless aql is position independent, resolves and write-protects its
# relocations at startup, and has stack protection and FORTIFY_SOURCE checks, in
# its own code, in the C client's and in each static library built here.
function assert_hardening() {
	local platform
	platform="$(uname -s)-$(uname -m)"
	local bin="target/$platform/bin/aql"
	local objects="target/$platform/obj"
	local client="modules/c-client"
	local client_objects="$client/target/$platform/obj/aerospike"
	local header segments dynamic libraries lib name symbols failures=""

	header=$(readelf -hW "$bin")
	segments=$(readelf -lW "$bin")
	dynamic=$(readelf -dW "$bin")

	if ! grep -qE 'Type: +DYN' <<<"$header"; then
		failures+="aql isn't a position-independent executable"$'\n'
	fi
	if ! grep -q GNU_RELRO <<<"$segments" || ! grep -qE 'BIND_NOW|Flags:.* NOW' <<<"$dynamic"; then
		failures+="aql isn't linked with full RELRO"$'\n'
	fi

	libraries=$(static_libraries "$bin.map" "$platform")
	# Without these the map wasn't read right, and the check would pass on nothing, or aql
	# linked a copy from outside the tree, which isn't the one that was built.
	for lib in "$client/target/$platform/lib/libaerospike.a" \
		"modules/secret-agent-client/target/$platform/lib/libsecret-agent-client-c.a" \
		modules/jansson/src/.libs/libjansson.a toml/libtoml.a; do
		if ! grep -qxF "$lib" <<<"$libraries"; then
			failures+="$lib isn't in $bin.map"$'\n'
		fi
	done

	# The binary's symbols can't show whose code has the checks, so look at aql's
	# objects and at each library by itself. libaerospike.a holds common's, mod-lua's
	# and Lua's objects too, so look at the client's own objects as well.
	for lib in "$objects" "$client_objects" $libraries; do
		case "$lib" in
		"$objects") name="aql's own code ($lib)" ;;
		"$client_objects") name="the C client's own code ($lib)" ;;
		*) name="$lib" ;;
		esac
		if ! symbols=$(if [ -d "$lib" ]; then find "$lib" -name '*.o' -exec nm -u {} +; else nm -u "$lib"; fi); then
			failures+="can't read the symbols of $name"$'\n'
			continue
		fi
		if ! grep -q __stack_chk_fail <<<"$symbols"; then
			failures+="$name has no stack protection"$'\n'
		fi
		# At level 2 nothing in the Secret Agent client is a call FORTIFY_SOURCE can check.
		if [[ "$lib" == */libsecret-agent-client-c.a ]]; then
			continue
		fi
		# Anchored at the end, so that __stack_chk_fail and arm64's __stack_chk_guard don't count.
		if ! grep -qE '__[a-z]+_chk$' <<<"$symbols"; then
			failures+="$name isn't built with FORTIFY_SOURCE"$'\n'
		fi
	done

	# Last, since set -x prints each library's symbols above.
	if [ -n "$failures" ]; then
		printf '%s' "$failures" >&2
		return 1
	fi
	echo "assert_hardening: aql, the C client and these libraries are hardened: ${libraries//$'\n'/ }"
}

function build_packages() {
	if [ "${ENV_DISTRO:-}" = "" ]; then
		echo "ENV_DISTRO is not set" >&2
		return 1
	fi
	GIT_DIR=$(git rev-parse --show-toplevel)
	PKG_DIR="$GIT_DIR/pkg"

	# build (AQL_VERSION must match packaged SemVer; git describe lags until tag exists)
	cd "$GIT_DIR" || exit 1
	VERSION=${PKG_VERSION:-$(git describe --tags --always --abbrev=9)}
	export VERSION
	export AQL_VERSION="${VERSION}"
	# The modules too: make doesn't rebuild them when only the build flags change.
	make clean
	make cleanmodules
	make

	assert_dynamic_deps
	assert_system_openssl
	assert_hardening

	echo "build_package.sh version: ${VERSION}"

	# package
	cd "$PKG_DIR" || exit 1
	echo "building package for $BUILD_DISTRO"

	if [[ $ENV_DISTRO == *"ubuntu"* ]]; then
		make deb
	elif [[ $ENV_DISTRO == *"debian"* ]]; then
		make deb
	elif [[ $ENV_DISTRO == *"el"* ]]; then
		make rpm
	elif [[ $ENV_DISTRO == *"amzn"* ]]; then
		make rpm
	else
		make tar
	fi

	mkdir -p /tmp/output/"$ENV_DISTRO"
	cp -a "$PKG_DIR"/target/* /tmp/output/"$ENV_DISTRO"
}
