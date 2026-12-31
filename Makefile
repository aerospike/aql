# Copyright 2015 Aerospike
# SPDX-License-Identifier: Apache-2.0

include project/build.makefile

CLIENT_PATH = ./modules/c-client
JANSSON_PATH = ./modules/jansson
LUA_DIR = $(CLIENT_PATH)/modules/lua
SECRET_CLIENT_PATH = ./modules/secret-agent-client
TOML_PATH = ./toml

# if this is an m1 mac using homebrew
# add the new homebrew lib and include path
# incase dependencies are installed there
# NOTE: /usr/local/include will be checked first
M1_HOME_BREW =
ifeq ($(OS),Darwin)
  ifneq ($(wildcard /opt/homebrew),)
    M1_HOME_BREW = true
  endif
endif


# M1 macs brew install openssl under /opt/homebrew/opt/openssl
# set OPENSSL_PREFIX to the prefix for your openssl if it is installed elsewhere
OPENSSL_PREFIX ?= /usr/local/opt/openssl
ifdef M1_HOME_BREW
  OPENSSL_PREFIX = /opt/homebrew/opt/openssl
endif

# Same prefix as the OpenSSL libs below. On Linux the default dir does not exist, so this -I is a no-op.
ifeq ($(OPENSSL_STATIC_PATH),)
  OPENSSL_INCLUDE = $(abspath $(OPENSSL_PREFIX)/include)
else
  OPENSSL_INCLUDE = $(abspath $(OPENSSL_STATIC_PATH)/../include)
endif

ifeq ($(OS),Darwin)
  CFLAGS += -D_DARWIN_UNLIMITED_SELECT
endif

DIR_INCLUDE += /usr/local/include
DIR_INCLUDE += $(CLIENT_PATH)/src/include
DIR_INCLUDE += $(CLIENT_PATH)/modules/common/src/include
DIR_INCLUDE += $(CLIENT_PATH)/modules/mod-lua/src/include
DIR_INCLUDE += $(CLIENT_PATH)/modules/base/src/include

ifdef M1_HOME_BREW
  DIR_INCLUDE += -I/opt/homebrew/include
endif

INCLUDES = $(DIR_INCLUDE:%=-I%) 

# Not every distro's compiler turns these on by itself: EL's, Amazon Linux's and
# Debian's don't. They apply to the libraries built here too, since they parse
# what the server, the Secret Agent and the config files send. _FORTIFY_SOURCE
# needs optimization. build_package.sh checks the Linux builds for them. On macOS,
# Apple clang already turns on _FORTIFY_SOURCE=2, stack protection and PIE, so
# these only raise stack protection to strong.
HARDENING_CFLAGS = -fstack-protector-strong
# Ubuntu 24.04's and 26.04's gcc set _FORTIFY_SOURCE=3 by themselves. Setting 2 would lower it.
ifeq ($(shell $(CC) -O2 -dM -E - </dev/null 2>/dev/null | grep _FORTIFY_SOURCE),)
  HARDENING_CFLAGS += -D_FORTIFY_SOURCE=2
endif
ifneq ($(OS),Darwin)
  HARDENING_LDFLAGS = -pie -Wl,-z,relro,-z,now
endif

CFLAGS = -std=gnu11 -O2 -fno-common -fno-strict-aliasing -fPIC -Wall $(AS_CFLAGS) -DMARCH_$(ARCH) -D_FILE_OFFSET_BITS=64 -D_REENTRANT -D_GNU_SOURCE
CFLAGS += $(HARDENING_CFLAGS)
CFLAGS += $(INCLUDES) -I$(JANSSON_PATH)/src -I$(TOML_PATH)/
CFLAGS += -I$(SECRET_CLIENT_PATH)/src/include -I$(OPENSSL_INCLUDE)
LDFLAGS += $(HARDENING_LDFLAGS)
# build_package.sh reads the static libraries that aql links from the map. The option isn't in LDFLAGS: when the
# environment has LDFLAGS, make exports ours to jansson's configure, which runs where the map's path doesn't exist.
ifneq ($(OS),Darwin)
  aql_flags = -Wl,-Map=$(TARGET_BIN)/aql.map
endif

ifeq ($(OS),Darwin)
  LIBRARIES += $(CLIENT_PATH)/$(TARGET_LIB)/libaerospike.a
  LIBRARIES += $(SECRET_CLIENT_PATH)/$(TARGET_LIB)/libsecret-agent-client-c.a
  LIBRARIES += $(JANSSON_PATH)/src/.libs/libjansson.a
  LIBRARIES += $(TOML_PATH)/libtoml.a
else
  LIBRARIES += -L$(CLIENT_PATH)/$(TARGET_LIB) -Wl,-l,:libaerospike.a
  LIBRARIES += -L$(SECRET_CLIENT_PATH)/$(TARGET_LIB) -Wl,-l,:libsecret-agent-client-c.a
  LIBRARIES += -L$(JANSSON_PATH)/src/.libs -Wl,-l,:libjansson.a
  LIBRARIES += -L$(TOML_PATH) -Wl,-l,:libtoml.a
endif

# After the directories above, so that aql doesn't link an installed copy of a library built here.
LIBRARIES += -L/usr/local/lib

ifdef M1_HOME_BREW
  LIBRARIES += -L/opt/homebrew/lib
endif

ifeq ($(OPENSSL_STATIC_PATH),)
  LIBRARIES += -L$(OPENSSL_PREFIX)/lib
  LIBRARIES += -lssl
  LIBRARIES += -lcrypto
else
  LIBRARIES += $(OPENSSL_STATIC_PATH)/libssl.a
  LIBRARIES += $(OPENSSL_STATIC_PATH)/libcrypto.a
endif

# Use the Lua submodule?  [By default, yes.]
USE_LUAMOD = 1

# Use LuaJIT instead of Lua?  [By default, no.]
USE_LUAJIT = 0

# Permit easy overriding of the default.
ifeq ($(USE_LUAJIT),1)
  USE_LUAMOD = 0
endif

ifeq ($(and $(USE_LUAMOD:0=),$(USE_LUAJIT:0=)),1)
  $(error Only at most one of USE_LUAMOD or USE_LUAJIT may be enabled (i.e., set to 1.))
endif

ifeq ($(USE_LUAJIT),1)
  ifeq ($(OS),Darwin)
    LDFLAGS += -pagezero_size 10000 -image_base 100000000
  endif
else
  ifeq ($(USE_LUAMOD),0)
    # Find where the Lua development package is installed in the build environment.
    ifeq ($(OS),Darwin)
      LUA_LIB = -L/usr/local/lib
    else
      INCLUDE_LUA_5_1 = /usr/include/lua5.1
      ifneq ($(wildcard $(INCLUDE_LUA_5_1)),)
	LUA_SUFFIX = 5.1
      endif
    endif
    LUA_LIB += -llua$(LUA_SUFFIX)
  endif
endif

# Readline: prefer static linking to eliminate the libreadline.so runtime dep.
# Fall back to dynamic if libreadline.a is absent. Debian/Ubuntu libreadline-dev
# ships the .a; RHEL-family readline-devel does not, so CI builds readline from
# source there (build_readline_static in install_deps.sh). build_package.sh
# rejects binaries that link readline dynamically, keeping packages airgap-safe.
# macOS: always dynamic; -lreadline resolves to the system libedit shim
# (SDK libreadline.tbd -> libedit.tbd), present on every macOS.
ifeq ($(OS),Darwin)
  READLINE_LIB := -lreadline
else
  _READLINE_A := $(firstword $(wildcard \
      /usr/local/lib/libreadline.a \
      /usr/lib/libreadline.a \
      /usr/lib64/libreadline.a \
      /usr/lib/$(shell uname -m)-linux-gnu/libreadline.a))
  ifneq ($(_READLINE_A),)
    # Static: bracket readline+history; tinfo resolved dynamically after -Wl,-Bdynamic.
    READLINE_LIB := -Wl,-Bstatic -lreadline -lhistory -Wl,-Bdynamic -ltinfo
  else
    # Dynamic fallback: tinfo is satisfied transitively via libreadline.so.
    READLINE_LIB := -lreadline -lhistory
  endif
endif

LIBRARIES += $(LUA_LIB) -lpthread -lm $(READLINE_LIB) -lz
ifneq ($(OS),Darwin)
  LIBRARIES += -lrt -ldl -lz
endif

# Static link libyaml to avoid runtime dependency
ifeq ($(OS),Darwin)
  ifdef M1_HOME_BREW
    LIBYAML_STATIC := /opt/homebrew/lib/libyaml.a
  else
    LIBYAML_STATIC := /usr/local/lib/libyaml.a
  endif
else
  # Linux: try common static library locations
  ifneq ($(wildcard /usr/lib64/libyaml.a),)
    LIBYAML_STATIC := /usr/lib64/libyaml.a
  else ifneq ($(wildcard /usr/lib/$(shell uname -m)-linux-gnu/libyaml.a),)
    LIBYAML_STATIC := /usr/lib/$(shell uname -m)-linux-gnu/libyaml.a
  else ifneq ($(wildcard /usr/lib/libyaml.a),)
    LIBYAML_STATIC := /usr/lib/libyaml.a
  endif
endif

ifeq ($(LIBYAML_STATIC),)
  $(error libyaml.a static library not found. Install libyaml-devel (RHEL) or libyaml-dev (Debian/Ubuntu))
endif

LIBRARIES += $(LIBYAML_STATIC)

# Embed aql --version string: default from git; CI passes AQL_VERSION to match VERSION.
# Embedded whole: print_version() splits it, so 9.2.10-rc1 reports
# "Version 9.2.10 / Build rc1".
AQL_VERSION ?= $(shell git describe --tags --always)
CFLAGS += -DAQL_VERSION=\"$(AQL_VERSION)\"

##
## MAIN
##

.DEFAULT_GOAL := all

all: toml jansson c-client secret-agent-client aql

LEXER_SRC = sql-lexer.c
.SECONDARY: $(LEXER_SRC)

OBJECTS = 
OBJECTS += main.o
OBJECTS += asql.o
OBJECTS += $(LEXER_SRC:.c=.o)
OBJECTS += asql_decode.o
OBJECTS += asql_explain.o
OBJECTS += asql_info.o
OBJECTS += asql_info_parser.o
OBJECTS += asql_key.o
OBJECTS += asql_parser.o
OBJECTS += asql_print.o
OBJECTS += asql_tokenizer.o
OBJECTS += asql_query.o
OBJECTS += asql_scan.o
OBJECTS += asql_value.o
OBJECTS += asql_conf.o
OBJECTS += json.o
OBJECTS += renderer/json_renderer.o
OBJECTS += renderer/table.o
OBJECTS += renderer/no_renderer.o
OBJECTS += renderer/raw_renderer.o
$(info ${OBJECTS})
aql: $(call objects, $(OBJECTS)) $(TOML_PATH)/libtoml.a | $(TARGET_BIN) $(SECRET_CLIENT_PATH)/$(TARGET_LIB)/libsecret-agent-client-c.a
	$(call executable, $(empty), $(empty), $(empty), $(LDFLAGS), $(LIBRARIES))

.PHONY: c-client
c-client: $(CLIENT_PATH)/$(TARGET_LIB)/libaerospike.a

# The flags go in CC: the client's mod-lua sets EXT_CFLAGS itself, so it would drop them.
$(CLIENT_PATH)/$(TARGET_LIB)/libaerospike.a: | $(LUA_DIR)/liblua.a
	$(MAKE) -C $(CLIENT_PATH) CC="$(CC) $(HARDENING_CFLAGS)"

# mod-lua builds Lua with -fno-stack-protector, but only when there's no liblua.a. So build it first, with the
# flags of mod-lua's project/modules.mk, except that one. make -B undoes this. Once modules/c-client has
# CLIENT-6326, drop this rule, and pass the hardening flags to the client in EXT_CFLAGS instead of CC.
ifeq ($(OS),Darwin)
  LUA_CFLAGS = -DLUA_USE_MACOSX
else
  LUA_CFLAGS = -DLUA_USE_LINUX
endif
ifeq ($(ARCH),x86_64)
  LUA_CFLAGS += -march=nocona
else ifeq ($(ARCH),aarch64)
  LUA_CFLAGS += -mcpu=neoverse-n1
endif

$(LUA_DIR)/liblua.a:
	$(MAKE) -C $(LUA_DIR) CC="$(CC)" CFLAGS="-Wall -O2 -std=c99 -fPIC -fno-common -g $(LUA_CFLAGS) $(HARDENING_CFLAGS)" a


.PHONY: jansson
jansson: $(JANSSON_PATH)/src/.libs/libjansson.a 

$(JANSSON_PATH)/src/.libs/libjansson.a: $(JANSSON_PATH)/Makefile 
	$(MAKE) -C $(JANSSON_PATH)

$(JANSSON_PATH)/Makefile: $(JANSSON_PATH)/configure
	cd $(JANSSON_PATH) && ./configure CFLAGS="-O2 -fPIC $(HARDENING_CFLAGS)"

$(JANSSON_PATH)/configure:
	cd $(JANSSON_PATH) && autoupdate && autoreconf -i

.INTERMEDIATE: $(JANSSON_PATH)/Makefile $(JANSSON_PATH)/configure

.PHONY: secret-agent-client $(SECRET_CLIENT_PATH)/$(TARGET_LIB)/libsecret-agent-client-c.a
secret-agent-client: $(SECRET_CLIENT_PATH)/$(TARGET_LIB)/libsecret-agent-client-c.a

# Static library only; its Makefile ignores our CFLAGS, so the include paths go in INC_PATH.
$(SECRET_CLIENT_PATH)/$(TARGET_LIB)/libsecret-agent-client-c.a: | $(JANSSON_PATH)/src/.libs/libjansson.a
	$(MAKE) -C $(SECRET_CLIENT_PATH) $(TARGET_LIB)/libsecret-agent-client-c.a \
		INC_PATH="src/include $(abspath $(JANSSON_PATH)/src) $(OPENSSL_INCLUDE)" \
		CFLAGS="-fPIC -g -O2 $(HARDENING_CFLAGS)"

.PHONY: toml
toml: $(TOML_PATH)/libtoml.a

# Rebuilt, and aql relinked, when the parser changes.
$(TOML_PATH)/libtoml.a: $(TOML_PATH)/toml.c $(TOML_PATH)/toml.h
	$(MAKE) -C toml CC="$(CC)" EXT_CFLAGS="-fPIC $(HARDENING_CFLAGS)"


install:
	if [ ! -e /opt/aerospike/bin ]; then mkdir -p /opt/aerospike/bin; fi
	cp -p $(TARGET_BIN)/aql /opt/aerospike/bin/.
	if [ -f /usr/bin/aql ]; then rm /usr/bin/aql; fi
	ln -s /opt/aerospike/bin/aql /usr/bin/aql

tags etags:
	etags `find . $(JANSSON_PATH) -name "*.[chl]"`

# jansson's clean target is in its generated Makefile, which make deletes after each build (.INTERMEDIATE). A hand-run
# configure or a make that was killed can leave that Makefile, so delete it too: with it there, make doesn't run
# configure, and jansson keeps its old flags.
.PHONY: cleanmodules
cleanmodules:
	$(MAKE) -C $(CLIENT_PATH) clean
	$(MAKE) -C $(SECRET_CLIENT_PATH) clean
	$(MAKE) -C toml clean
	$(MAKE) -C $(LUA_DIR) clean
	rm -rf $(JANSSON_PATH)/src/.libs
	rm -f $(JANSSON_PATH)/src/*.o $(JANSSON_PATH)/src/*.lo $(JANSSON_PATH)/src/*.la $(JANSSON_PATH)/src/Makefile $(JANSSON_PATH)/Makefile

E2E_TEST_CMD = pytest --disable-warnings --ignore=test/fips_test.py test/
FIPS_TEST_CMD = pytest --disable-warnings test/fips_test.py
# The suites that start an Enterprise Edition server (utils.run_containers). CI runs them against each
# supported server version, set by AEROSPIKE_VERSION, as in: AEROSPIKE_VERSION=8.1 make test-server
SERVER_TESTS = $(sort $(shell grep -l 'utils\.run_containers' test/*_test.py))
SERVER_TEST_CMD = pytest --disable-warnings $(SERVER_TESTS)

.PHONY: init
init:
	pipenv install --dev
	pipenv graph

.PHONY: test
test: all
	pipenv run $(E2E_TEST_CMD)

.PHONY: test-server
test-server: all
	$(if $(SERVER_TESTS),,$(error no test/*_test.py calls utils.run_containers))
	pipenv run $(SERVER_TEST_CMD)

.PHONY: fips
fips:
	pipenv run $(FIPS_TEST_CMD)

.PHONY: cleanall
cleanall: clean cleanmodules
