#!/usr/bin/env bats
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Tests for build_package.sh's assert_hardening, which stops a Linux package
# build when aql, or a static library it links, wasn't built with the hardening
# flags, and for its assert_dynamic_deps, which stops one when aql loads a
# library the packages don't allow.
#
# readelf, nm, uname and make are stubs, so these need no build and run on every
# push. The packages built in build-check.yml run the real thing.

setup() {
  BUILD_PACKAGE="$(cd "$BATS_TEST_DIRNAME/.." && pwd)/build_package.sh"
  TREE="$BATS_TEST_TMPDIR/tree"
  STUBS="$BATS_TEST_TMPDIR/stubs"
  export SYMBOLS="$BATS_TEST_TMPDIR/symbols"
  mkdir -p "$TREE" "$STUBS" "$SYMBOLS"
  cd "$TREE" || return
  platform Linux-x86_64

  cat >"$STUBS/uname" <<'STUB'
#!/usr/bin/env bash
case "$1" in -s) echo "${PLATFORM%%-*}" ;; -m) echo "${PLATFORM#*-}" ;; esac
STUB
  cat >"$STUBS/readelf" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  -hW) echo "  Type:                              ${ELF_TYPE:-DYN (Position-Independent Executable file)}" ;;
  -lW) echo "  ${ELF_SEGMENT:-GNU_RELRO}      0x0fd000" ;;
  -dW) echo " 0x000000006ffffffb (FLAGS_1)            Flags: ${ELF_FLAGS:-NOW PIE}" ;;
  -d) printf ' 0x0000000000000001 (NEEDED)             Shared library: [%s]\n' $ELF_NEEDED ;;
esac
STUB
  # Each library's undefined symbols are in a file named for it, or in "default".
  # Objects are aql's own, in "aql", or the C client's own, in "client".
  cat >"$STUBS/nm" <<'STUB'
#!/usr/bin/env bash
shift
for file; do
  name=$(basename "$file")
  case "$file" in modules/c-client/*.o) name=client ;; *.o) name=aql ;; esac
  if [[ -e "$SYMBOLS/$name.missing" ]]; then
    echo "nm: '$file': No such file" >&2
    exit 1
  fi
  if [[ -e "$SYMBOLS/$name" ]]; then cat "$SYMBOLS/$name"; else cat "$SYMBOLS/default"; fi
done
STUB
  chmod +x "$STUBS"/*
  PATH="$STUBS:$PATH"

  hardened >"$SYMBOLS/default"
}

platform() {
  export PLATFORM="$1"
  mkdir -p "target/$PLATFORM/bin" "target/$PLATFORM/obj"
  touch "target/$PLATFORM/obj/main.o"
  mkdir -p "modules/c-client/target/$PLATFORM/obj/aerospike"
  touch "modules/c-client/target/$PLATFORM/obj/aerospike/aerospike.o"
  # As GNU ld writes it.
  cat >"target/$PLATFORM/bin/aql.map" <<MAP
Archive member included to satisfy reference by file (symbol)

./modules/c-client/target/$PLATFORM/lib/libaerospike.a(aerospike.o)
                              target/$PLATFORM/obj/main.o (aerospike_init)
./modules/secret-agent-client/target/$PLATFORM/lib/libsecret-agent-client-c.a(sa_client.o)
                              target/$PLATFORM/obj/asql_conf.o (sa_get_secret)
./modules/jansson/src/.libs/libjansson.a(dump.o)
                              target/$PLATFORM/obj/json.o (json_dumps)
./toml/libtoml.a(toml.o)      target/$PLATFORM/obj/asql_conf.o (toml_parse)
/usr/lib/gcc/x86_64-redhat-linux/14/../../../../lib64/libreadline.a(readline.o)
                              target/$PLATFORM/obj/main.o (readline)
/usr/lib/gcc/x86_64-linux-gnu/13/../../../x86_64-linux-gnu/libyaml.a(api.o)
                              ./modules/c-client/target/$PLATFORM/lib/libaerospike.a(as_config_file.o) (yaml_parser_initialize)
/usr/lib/gcc/x86_64-redhat-linux/14/libgcc.a(lse-init.o)
                              target/$PLATFORM/obj/main.o (init_have_lse_atomics)
/usr/lib64/libc_nonshared.a(atexit.oS)
                              target/$PLATFORM/obj/main.o (atexit)

As-needed library included to satisfy reference by file (symbol)

libssl.so.3                   ./modules/c-client/target/$PLATFORM/lib/libaerospike.a(as_tls.o) (SSL_new@@OPENSSL_3.0.0)

Memory Configuration

/somewhere/libnotlinked.a(x.o)
MAP
}

hardened() { printf '                 U %s\n' malloc __stack_chk_fail __snprintf_chk; }
unhardened() { printf '                 U %s\n' malloc snprintf; }

assert_hardening() {
  run bash -c 'source "$1"; set +x; assert_hardening' _ "$BUILD_PACKAGE"
}

@test "a hardened x86_64 build passes" {
  assert_hardening
  [ "$status" -eq 0 ]
  [[ "$output" == *"these libraries are hardened:"* ]]
}

@test "a hardened aarch64 build passes" {
  platform Linux-aarch64
  { hardened; echo "                 U __stack_chk_guard"; } >"$SYMBOLS/default"
  assert_hardening
  [ "$status" -eq 0 ]
}

@test "aarch64's __stack_chk_guard isn't taken for a FORTIFY_SOURCE check" {
  platform Linux-aarch64
  printf '                 U %s\n' __stack_chk_fail __stack_chk_guard >"$SYMBOLS/aql"
  assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"aql's own code (target/Linux-aarch64/obj) isn't built with FORTIFY_SOURCE"* ]]
  [[ "$output" != *"has no stack protection"* ]]
}

@test "each library built here is checked, and named when it fails" {
  local lib
  for lib in libaerospike.a libaerospike-common.a libmod_lua.a liblua.a libjansson.a libtoml.a libreadline.a; do
    unhardened >"$SYMBOLS/$lib"
    assert_hardening
    rm "$SYMBOLS/$lib"
    [ "$status" -ne 0 ]
    [ "$(grep -c "/$lib has no stack protection" <<<"$output")" -eq 1 ]
    [ "$(grep -c "/$lib isn't built with FORTIFY_SOURCE" <<<"$output")" -eq 1 ]
    # and no other
    [ "$(grep -cE "has no stack|isn't built with" <<<"$output")" -eq 2 ]
  done
}

@test "the C client's own objects are checked, since libaerospike.a also holds other libraries' objects" {
  local dir="modules/c-client/target/Linux-x86_64/obj/aerospike"
  unhardened >"$SYMBOLS/client"
  assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"the C client's own code ($dir) has no stack protection"* ]]
  [[ "$output" == *"the C client's own code ($dir) isn't built with FORTIFY_SOURCE"* ]]

  # with no objects there's nothing to show it's hardened
  rm "$dir"/*
  assert_hardening
  [ "$status" -ne 0 ]
}

@test "what failed is at the end of the log, after the symbols that set -x prints" {
  unhardened >"$SYMBOLS/aql"
  run bash -c 'source "$1"; assert_hardening' _ "$BUILD_PACKAGE"
  [ "$status" -ne 0 ]
  [[ "$(tail -n 5 <<<"$output")" == *"aql's own code (target/Linux-x86_64/obj) has no stack protection"* ]]
}

@test "the Secret Agent client needs stack protection, but no FORTIFY_SOURCE check" {
  printf '                 U %s\n' malloc __stack_chk_fail >"$SYMBOLS/libsecret-agent-client-c.a"
  assert_hardening
  [ "$status" -eq 0 ]

  unhardened >"$SYMBOLS/libsecret-agent-client-c.a"
  assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"/libsecret-agent-client-c.a has no stack protection"* ]]
}

@test "the distro's, the compiler's and unlinked libraries are skipped" {
  local lib
  for lib in libyaml.a libgcc.a libc_nonshared.a libnotlinked.a; do
    unhardened >"$SYMBOLS/$lib"
  done
  assert_hardening
  [ "$status" -eq 0 ]
  [[ "$output" != *libyaml.a* ]]
}

@test "a library that can't be read fails" {
  touch "$SYMBOLS/liblua.a.missing"
  assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"can't read the symbols of modules/c-client/modules/lua/liblua.a"* ]]
}

@test "objects that can't be read fail, and don't hide the other failures" {
  local name what
  unhardened >"$SYMBOLS/libtoml.a"
  for name in aql client; do
    touch "$SYMBOLS/$name.missing"
    ELF_TYPE="EXEC (Executable file)" assert_hardening
    rm "$SYMBOLS/$name.missing"
    [ "$status" -ne 0 ]
    case "$name" in aql) what="aql's own code" ;; client) what="the C client's own code" ;; esac
    [[ "$output" == *"can't read the symbols of $what"* ]]
    [[ "$output" == *"aql isn't a position-independent executable"* ]]
    [[ "$output" == *"toml/libtoml.a has no stack protection"* ]]
  done
}

@test "a copy of a library from outside the tree fails" {
  local map="target/$PLATFORM/bin/aql.map" lib
  cp "$map" "$BATS_TEST_TMPDIR/aql.map"
  for lib in libaerospike.a libsecret-agent-client-c.a libjansson.a libtoml.a; do
    sed -E "s#^\./[^ (]*/$lib\(#/usr/local/lib/$lib(#" "$BATS_TEST_TMPDIR/aql.map" >"$map"
    grep -q "^/usr/local/lib/$lib(" "$map"
    assert_hardening
    [ "$status" -ne 0 ]
    [[ "$output" == *"/$lib isn't in $map"* ]]
  done
}

@test "an empty or missing map fails" {
  : >"target/$PLATFORM/bin/aql.map"
  assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"libjansson.a isn't in target/Linux-x86_64/bin/aql.map"* ]]

  rm "target/$PLATFORM/bin/aql.map"
  assert_hardening
  [ "$status" -ne 0 ]
}

@test "aql has to be a PIE with full RELRO" {
  ELF_TYPE="EXEC (Executable file)" assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"aql isn't a position-independent executable"* ]]

  ELF_FLAGS="PIE" assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"aql isn't linked with full RELRO"* ]]

  ELF_SEGMENT="LOAD" assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"aql isn't linked with full RELRO"* ]]
}

@test "a library that isn't on the list of allowed ones fails, by name" {
  export ENV_DISTRO=el10 ELF_NEEDED="libc.so.6 libreadline.so.8"
  run bash -c 'source "$1"; set +x; assert_dynamic_deps' _ "$BUILD_PACKAGE"
  [ "$status" -ne 0 ]
  [[ "$output" == *"unexpected dynamic dependency libreadline.so.8"* ]]
  [[ "$output" != *"unexpected dynamic dependency libc.so.6"* ]]
}

# Guards against reading the list from a pipe: grep -q exits at a match, a printf that is still writing the
# rest then fails, and pipefail makes that a failed check, now and then. A slow printf makes it every time.
@test "an allowed library passes, however slowly the list is written" {
  export ENV_DISTRO=el10 ELF_NEEDED="libc.so.6 libpthread.so.0 libcrypto.so.3"
  run bash -c '
    source "$1"
    set +x
    printf() { local arg; for arg in "${@:2}"; do builtin printf "$1" "$arg"; sleep 0.02; done; }
    assert_dynamic_deps' _ "$BUILD_PACKAGE"
  [ "$status" -eq 0 ]
}

@test "build_packages cleans the modules before it builds" {
  git init -q "$TREE"
  # Stops at the build, the first make with no arguments.
  cat >"$STUBS/make" <<'STUB'
#!/usr/bin/env bash
echo "make $*" >>"$MAKE_LOG"
[[ $# -gt 0 ]]
STUB
  chmod +x "$STUBS/make"
  export MAKE_LOG="$BATS_TEST_TMPDIR/make.log"
  ENV_DISTRO=el10 BUILD_DISTRO=el10 PKG_VERSION=9.4.0 run bash -c 'source "$1"; build_packages' _ "$BUILD_PACKAGE"
  [ "$status" -ne 0 ]
  [ "$(cat "$MAKE_LOG")" = $'make clean\nmake cleanmodules\nmake ' ]
}
