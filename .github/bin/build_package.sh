#!/usr/bin/env bash
set -xeuo pipefail

function assert_dynamic_deps() {
	local allowed="libc.so.6 libm.so.6 libpthread.so.0 libdl.so.2 librt.so.1
		libgcc_s.so.1 libz.so.1 libtinfo.so.6 ld-linux-x86-64.so.2 ld-linux-aarch64.so.1"
	if [ "$ENV_DISTRO" = "el8" ]; then
		allowed+=" libssl.so.1.1 libcrypto.so.1.1"
	else
		allowed+=" libssl.so.3 libcrypto.so.3"
	fi

	local lib fail=0
	local bin
	bin="target/$(uname -s)-$(uname -m)/bin/aql"
	local needed
	needed=$(readelf -d "$bin" | awk '/\(NEEDED\)/ { gsub(/[][]/, "", $NF); print $NF }')
	echo "aql DT_NEEDED:" $needed
	for lib in $needed; do
		if ! printf '%s\n' $allowed | grep -qxF "$lib"; then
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

# Fails unless aql is position independent, resolves and write-protects its
# relocations at startup, and has stack protection and FORTIFY_SOURCE checks,
# in its own code and in the C client's.
function assert_hardening() {
	local platform
	platform="$(uname -s)-$(uname -m)"
	local bin="target/$platform/bin/aql"
	local header segments dynamic symbols client fail=0

	header=$(readelf -hW "$bin")
	segments=$(readelf -lW "$bin")
	dynamic=$(readelf -dW "$bin")
	symbols=$(readelf --dyn-syms -W "$bin")

	if ! grep -qE 'Type: +DYN' <<<"$header"; then
		echo "aql isn't a position-independent executable" >&2
		fail=1
	fi
	if ! grep -q GNU_RELRO <<<"$segments" || ! grep -qE 'BIND_NOW|Flags:.* NOW' <<<"$dynamic"; then
		echo "aql isn't linked with full RELRO" >&2
		fail=1
	fi
	if ! grep -q __stack_chk_fail <<<"$symbols"; then
		echo "aql has no stack protection" >&2
		fail=1
	fi
	# On arm64, glibc also exports __stack_chk_guard, which isn't a FORTIFY_SOURCE check.
	if ! grep -qE '__[a-z]+_chk' <<<"$(grep -vE '__stack_chk_(fail|guard)' <<<"$symbols")"; then
		echo "aql isn't built with FORTIFY_SOURCE" >&2
		fail=1
	fi

	# The binary's symbols can't show which objects have the checks, so look at
	# the client's library.
	client=$(nm -u "modules/c-client/target/$platform/lib/libaerospike.a" 2>/dev/null)
	if ! grep -q __stack_chk_fail <<<"$client"; then
		echo "the C client has no stack protection" >&2
		fail=1
	fi
	if ! grep -qE '__[a-z]+_chk$' <<<"$(grep -vE '__stack_chk_(fail|guard)' <<<"$client")"; then
		echo "the C client isn't built with FORTIFY_SOURCE" >&2
		fail=1
	fi
	return $fail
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
	make clean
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
