#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

set -xeuo pipefail

export FPM_VERSION="1.17.0"

BUILD_DEPS_REDHAT="readline which autoconf libtool openssl-devel zlib-devel"
BUILD_DEPS_AMAZON="readline which autoconf libtool flex openssl-devel zlib-devel"
BUILD_DEPS_UBUNTU="libreadline-dev flex autoconf automake libtool libyaml-dev zlib1g-dev"
BUILD_DEPS_DEBIAN="libreadline-dev flex autoconf automake libtool libyaml-dev zlib1g-dev"

# aql links readline and libyaml statically, so on EL and Amazon Linux, where
# they're built here, they get the hardening that aql's own code gets. -fPIC
# lets them link into a position-independent aql.
STATIC_LIB_CFLAGS="-O2 -fPIC -fstack-protector-strong -D_FORTIFY_SOURCE=2"

function build_readline_static() {
	local RL_VERSION="8.2"
	local RL_SHA256="3feb7171f16a84ee82ca18a36d7b9be109a52c04f492a053331d7d1095007c35"
	pushd /tmp
	curl -fsSL --retry 3 "https://ftp.gnu.org/gnu/readline/readline-${RL_VERSION}.tar.gz" -o "readline-${RL_VERSION}.tar.gz"
	echo "${RL_SHA256}  readline-${RL_VERSION}.tar.gz" | sha256sum -c -
	tar -xzf "readline-${RL_VERSION}.tar.gz"
	cd "readline-${RL_VERSION}"
	./configure --prefix=/usr --includedir=/usr/include --libdir=/usr/lib64 CFLAGS="$STATIC_LIB_CFLAGS"
	make -j"$(nproc)" SHLIB_LIBS="-lncurses -ltinfo"
	make install
	popd
	rm -rf "/tmp/readline-${RL_VERSION}" "/tmp/readline-${RL_VERSION}.tar.gz"
}

function build_libyaml_static() {
	local LIBYAML_VERSION="0.2.7"
	local LIBYAML_SHA256="0c39256b8be0fc689f5c7bfdea1bc9f3fb1fd648468fd3cc6fd375e09ffb6f13"
	pushd /tmp
	curl -fsSL --retry 3 "https://github.com/yaml/libyaml/releases/download/${LIBYAML_VERSION}/yaml-${LIBYAML_VERSION}.tar.gz" -o yaml.tar.gz
	echo "${LIBYAML_SHA256}  yaml.tar.gz" | sha256sum -c -
	tar -xzf yaml.tar.gz
	cd "yaml-${LIBYAML_VERSION}"
	./configure --prefix=/usr --enable-static CFLAGS="$STATIC_LIB_CFLAGS"
	make -j"$(nproc)"
	make install
	popd
	rm -rf "/tmp/yaml-${LIBYAML_VERSION}" /tmp/yaml.tar.gz
}

function install_deps_debian12() {
	rm -rf /var/lib/apt/lists/*
	apt-get clean
	apt-get update -o Acquire::Retries=5
	apt-get install -y --no-install-recommends $BUILD_DEPS_DEBIAN ruby-rubygems make rpm git curl binutils \
		python3 python3-pip rsync libssl-dev lzma liblzma-dev libffi-dev build-essential ruby-dev
	gem install fpm -v "$FPM_VERSION"
	apt-get clean
	rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*
}

function install_deps_debian13() {
	rm -rf /var/lib/apt/lists/*
	apt-get clean
	apt-get update -o Acquire::Retries=5
	apt-get install -y --no-install-recommends $BUILD_DEPS_DEBIAN gcc-13 g++-13 ruby-rubygems make rpm git curl binutils \
		python3 python3-pip rsync libssl-dev lzma liblzma-dev libffi-dev ruby-dev build-essential
	update-alternatives --install /usr/bin/gcc gcc "$(which gcc-13)" 10
	update-alternatives --install /usr/bin/g++ g++ "$(which g++-13)" 10
	update-alternatives --install /usr/bin/cc cc "$(which gcc-13)" 10
	gem install fpm -v "$FPM_VERSION"
	apt-get clean
	rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*
}

function install_deps_ubuntu20.04() {
	rm -rf /var/lib/apt/lists/*
	apt-get clean
	apt-get update -o Acquire::Retries=5
	apt-get install -y --no-install-recommends $BUILD_DEPS_UBUNTU ruby make rpm git curl binutils \
		python3 python3-pip rsync libssl-dev lzma liblzma-dev libffi-dev build-essential ruby-dev
	gem install fpm -v "$FPM_VERSION"
	apt-get clean
	rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*
}

function install_deps_ubuntu22.04() {
	rm -rf /var/lib/apt/lists/*
	apt-get clean
	apt-get update -o Acquire::Retries=5
	apt-get install -y --no-install-recommends $BUILD_DEPS_UBUNTU ruby-rubygems make rpm git curl binutils \
		python3 python3-pip rsync libssl-dev lzma liblzma-dev libffi-dev build-essential ruby-dev
	gem install fpm -v "$FPM_VERSION"
	apt-get clean
	rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*
}

function install_deps_ubuntu24.04() {
	rm -rf /var/lib/apt/lists/*
	apt-get clean
	apt-get update -o Acquire::Retries=5
	apt-get install -y --no-install-recommends $BUILD_DEPS_UBUNTU ruby-rubygems make rpm git curl binutils \
		python3 python3-pip rsync libssl-dev lzma liblzma-dev libffi-dev build-essential ruby-dev
	gem install fpm -v "$FPM_VERSION"
	apt-get clean
	rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*
}

function install_deps_ubuntu26.04() {
	rm -rf /var/lib/apt/lists/*
	apt-get clean
	apt-get update -o Acquire::Retries=5
	# libterm-readline-perl-perl: provides Term::ReadLine so debconf can use
	# the Readline frontend instead of printing frontend-init warnings.
	apt-get install -y --no-install-recommends $BUILD_DEPS_UBUNTU ruby-rubygems make rpm git curl binutils \
		python3 python3-pip rsync libssl-dev lzma liblzma-dev libffi-dev build-essential ruby-dev \
		libterm-readline-perl-perl
	gem install fpm -v "$FPM_VERSION"
	apt-get clean
	rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*
}

function install_deps_el8() {
	dnf clean all
	dnf -y update
	dnf module enable -y ruby:2.7
	yum install -y "https://download.rockylinux.org/pub/rocky/8.10/AppStream/$(uname -m)/os/Packages/f/flex-2.6.1-9.el8.$(uname -m).rpm"
	dnf -y install $BUILD_DEPS_REDHAT gcc-c++ ruby ruby-devel rpm-build make git python3 python3-pip rsync wget ncurses-devel
	build_readline_static
	build_libyaml_static
	gem install --no-document fpm -v "$FPM_VERSION"
	dnf clean all
}

function install_deps_el9() {
	dnf clean all
	dnf -y update
	yum install -y "https://dl.rockylinux.org/vault/rocky/9.6/AppStream/$(uname -m)/os/Packages/f/flex-2.6.4-9.el9.$(uname -m).rpm"
	dnf -y install $BUILD_DEPS_REDHAT gcc ruby ruby-devel rpmdevtools make git python3 python3-pip rsync ncurses-devel
	build_readline_static
	build_libyaml_static
	gem install fpm -v "$FPM_VERSION"
	dnf clean all
}

function install_deps_el10() {
	dnf clean all
	dnf -y update
	yum install -y "https://dl.rockylinux.org/vault/rocky/10.0/AppStream/$(uname -m)/os/Packages/f/flex-2.6.4-19.el10.$(uname -m).rpm"
	dnf -y install $BUILD_DEPS_REDHAT gcc ruby ruby-devel rpmdevtools make git python3 python3-pip rsync ncurses-devel tar
	build_readline_static
	build_libyaml_static
	gem install fpm -v "$FPM_VERSION"
	dnf clean all
}

function install_deps_amzn2023() {
	dnf clean all
	dnf -y update
	dnf -y install $BUILD_DEPS_AMAZON gcc ruby ruby-devel rpmdevtools make git python3 python3-pip rsync ncurses-devel tar
	build_readline_static
	build_libyaml_static
	gem install fpm -v "$FPM_VERSION"
	dnf clean all
}
