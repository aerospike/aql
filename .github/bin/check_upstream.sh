#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Dependabot can't see the libraries that are built into aql: they are submodules,
# a copied source file, or tarballs that install_deps.sh downloads. This fails when
# one of them has a release, or for a library without releases a commit, that isn't
# in the table below.
#
# When it fails, read what changed, take the new version if aql needs it, and
# put it in the table either way. So the table has the newest version that someone
# has looked at, which may be newer than the one that aql uses.

set -euo pipefail

# name, repository, pattern of its release tags (or HEAD), newest known
LIBRARIES='
c-client             https://github.com/aerospike/aerospike-client-c    [0-9]+\.[0-9]+\.[0-9]+           8.0.0
secret-agent-client  https://github.com/aerospike/secrets-client-c      HEAD                             bc661278b4deb438fb3cc93cd3047e1dbfa0246e
jansson              https://github.com/akheron/jansson                 v[0-9]+\.[0-9]+(\.[0-9]+)?       v2.15.1
lua-5.4              https://github.com/lua/lua                         v5\.4\.[0-9]+                    v5.4.9
tomlc99              https://github.com/cktan/tomlc99                   HEAD                             62ce93ceb713dc49909d0fef1411f9d37bef83f2
libyaml              https://github.com/yaml/libyaml                    [0-9]+\.[0-9]+\.[0-9]+           0.2.7
readline             https://git.savannah.gnu.org/git/readline.git    readline-[0-9]+\.[0-9]+         readline-8.3
'

# A server can hang or fail for a moment, as Savannah's does.
export GIT_HTTP_LOW_SPEED_LIMIT=1000 GIT_HTTP_LOW_SPEED_TIME=15 GIT_TERMINAL_PROMPT=0

list_refs() {
	local try
	for try in 1 2 3; do
		git ls-remote "$@" && return
		sleep $((try * 5))
	done
	return 1
}

newest() {
	local repository="$1" pattern="$2" refs
	if [ "$pattern" = HEAD ]; then
		refs=$(list_refs "$repository" HEAD) || return
		cut -f 1 <<<"$refs"
	else
		refs=$(list_refs --tags --refs "$repository") || return
		awk -F refs/tags/ '{ print $2 }' <<<"$refs" | { grep -xE "$pattern" || true; } | sort -V | tail -1
	fi
}

fail=0
while read -r name repository pattern known; do
	[ -n "$name" ] || continue
	if ! found=$(newest "$repository" "$pattern") || [ -z "$found" ]; then
		echo "::error::$name: can't read the versions in $repository"
		fail=1
	elif [ "$found" != "$known" ]; then
		echo "::error::$name: $repository now has $found; the newest known was $known"
		fail=1
	else
		echo "$name: nothing newer than $known"
	fi
done <<<"$LIBRARIES"
exit "$fail"
