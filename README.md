# Aerospike Quick Look (Deprecated)

A SQL-like command-line interface (aql) used to browse data stored in Aerospike database.
The aql tool is deprecated and scheduled to be removed from the Aerospike tools package.  No new features will be added to aql. Data browsing alternatives include the [Aerospike JDBC driver](https://github.com/aerospike/aerospike-jdbc).


## Cloning the repo
```
git clone --recursive git@github.com:aerospike/aql.git
```

## Installing Dependencies

To run aql, install the `aerospike-tools` package or the aql package for your OS. These dependencies are for building aql from source. [.github/bin/install_deps.sh](.github/bin/install_deps.sh) installs the exact set the release packages are built with.

aql links libyaml statically, so the build needs `libyaml.a`. flex generates the SQL lexer from `src/main/sql-lexer.l`.

### Debian 12 and 13, Ubuntu 22.04, 24.04 and 26.04
```
sudo apt-get install build-essential autoconf automake libtool flex libreadline-dev libyaml-dev libssl-dev zlib1g-dev
```

### Red Hat Enterprise Linux 8, 9 and 10, Amazon Linux 2023
```
sudo dnf install gcc make autoconf automake libtool flex readline-devel ncurses-devel openssl-devel zlib-devel which tar gzip diffutils
```

On RHEL, flex is in the AppStream repository.

`libyaml-devel` has no static library, so build libyaml from source:
```
curl -fLO https://github.com/yaml/libyaml/releases/download/0.2.5/yaml-0.2.5.tar.gz
tar -xzf yaml-0.2.5.tar.gz
cd yaml-0.2.5
./configure --prefix=/usr --disable-shared CFLAGS="-O2 -fPIC"
make
sudo make install
```

### macOS
```
brew install automake libtool libyaml
```

## Building AQL
```
make clean
make
```

The aql binary will be in

- `target/{target}/bin/aql`

## FIPS 140-3

aql uses the host's OpenSSL for TLS, certificates and random bytes. When that OpenSSL is in FIPS mode, TLS uses only FIPS-approved cipher suites. What else to know on a FIPS host:

* **Log in with PKI** (`--auth PKI`). A password login hashes the password with bcrypt in the C client, outside OpenSSL's FIPS provider, and a server in FIPS mode refuses it.
* **Encrypt a client key with PKCS#8**, for example `openssl pkcs8 -topk8 -v2 aes-256-cbc -in key.pem -out key-pkcs8.pem`. A key encrypted in the traditional PEM format (`Proc-Type: 4,ENCRYPTED`) derives its key with MD5, and fails to load in FIPS mode with `unsupported`.
* **A record's digest is computed outside OpenSSL**, in the C client's own code: RIPEMD-160 of the record's set and key. It names the record, as the server expects, and doesn't protect data. The client's SHA-1 of a downloaded UDF module isn't used: `DESC MODULE` reads the module with an info command.
* **Use the packages, not the Docker image.** The `aerospike/aerospike-aql` image is built on Ubuntu 24.04, whose OpenSSL has no FIPS provider.

## Running the tests

The E2E tests start Aerospike servers and Secret Agents in Docker.
```
make init
make test
```

`test/secret_agent_server_test.py` also starts an Enterprise server with security enabled, so it needs a feature key file in `FEATKEY`. Without it the module is skipped, or fails when `CI` is set.
```
export FEATKEY=$(base64 < /path/to/features.conf)
pipenv run pytest --disable-warnings test/secret_agent_server_test.py
```

### Running the tests against another server version

Most suites start a single-node Enterprise Edition server from `aerospike/aerospike-server-enterprise:latest`, with the evaluation feature key the image carries in `/etc/aerospike/features.conf`, so they need no `FEATKEY`. Set `AEROSPIKE_VERSION` to another tag of that image to test against it. `make test-server` runs only those suites:
```
AEROSPIKE_VERSION=8.1 make test-server
```
CI runs `make test` against `latest`, and `make test-server` against each supported Database version.

### Running the FIPS tests
```
export FEATKEY=$(base64 < /path/to/features.conf)
make fips
```
Builds the el9 package from the working tree as the release workflow does, with `.github/bin/install_deps.sh` and `build_packages` in UBI 9.6, which takes several minutes. It installs the package into a clean UBI 9.6 container, whose OpenSSL stays at 3.2.2, and runs aql with that OpenSSL forced into FIPS mode, against a TLS server that requires client certificates. Set `AQL_FIPS_RPM` to the path of an el9 package to test that one instead. Not part of `make test`.

