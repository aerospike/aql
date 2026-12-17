# Aerospike Quick Look (Deprecated)

A SQL-like command-line interface (aql) used to browse data stored in Aerospike database.
The aql tool is deprecated and scheduled to be removed from the Aerospike tools package.  No new features will be added to aql. Data browsing alternatives include the [Aerospike JDBC driver](https://github.com/aerospike/aerospike-jdbc).


## Cloning the repo
```
git clone --recursive git@github.com:aerospike/aql.git
```

## Installing Dependencies

### Ubuntu 20 and Debian 10
```
sudo apt-get install libreadline8 libreadline-dev flex
```

### Ubuntu 18 and Debian 9
```
sudo apt-get install libreadline7 libreadline-dev flex
```

### Debian 8
```
sudo apt-get install libreadline6 libreadline-dev flex
```

### Red Hat Enterprise Linux and CentOS 7+ or Oracle Linux (Using Curl)
```
yum -y install readline readline-devel flex which
```

### MacOS
```
brew install automake libtool
```

### C client Dependencies
* Install the prerequisites of the C client, as described in its [repo's README](https://github.com/aerospike/aerospike-client-c?tab=readme-ov-file#build-prerequisites).

## Building AQL
```
make clean
make
```

The aql binary will be in

- `target/{target}/bin/aql`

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

### Running the FIPS tests
```
export FEATKEY=$(base64 < /path/to/features.conf)
make fips
```
Builds aql from the working tree in a RHEL 9 container and runs it with that container's OpenSSL forced into FIPS mode, against a TLS server that requires client certificates. Not part of `make test`. The first run builds the client image.

In FIPS mode, log in with PKI (`--auth PKI`). A password login hashes the password with bcrypt in the C client, outside OpenSSL's FIPS provider, and a server in FIPS mode refuses it.

