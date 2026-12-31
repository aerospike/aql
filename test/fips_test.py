# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

import os
import shutil
import tempfile
import unittest

import aerospike
from parameterized import parameterized

import utils
from secret_agent_server_test import admin_client, feature_key, pid_alive, put_once_permitted
from secret_agent_test import closed_port, make_ca, make_leaf, write
# Database 8.2.1, which allows TLS 1.3: the suite tests TLS 1.3 under FIPS mode too.
from tls_test import EE_IMAGE

# The release workflow builds and install-tests the el9 package in this image. Its openssl-libs is 3.2.2, and
# installing aql's package must leave it there: the package accepts any OpenSSL 3.
UBI_IMAGE = "redhat/ubi9:9.6"
OPENSSL_FLOOR = "3.2.2"
KEY_PASSWORD = "key-pw-9Xq2"
OWNER_LABEL = "aql-fips-owner"
FIPS_ENV = {"OPENSSL_FORCE_FIPS_MODE": "1"}
TLS_NAME = "fips-server"
TLS_PORT = 4333
PKI_USER = "fips-pki"
PASSWORD_USER = "fips-user"
PASSWORD = "fips-pw-5Rt8"
SELECT_SEED = "SELECT * FROM test.fips WHERE PK = 'seed'"
SEED_ROW = '| "seed" | 7 |'
NON_FIPS_CIPHER = "ECDHE-RSA-CHACHA20-POLY1305"
NON_FIPS_TLS13_SUITE = "TLS_CHACHA20_POLY1305_SHA256"

SERVER_CONF = """security {{
}}

service {{
	cluster-name aql-fips
	feature-key-file env-b64:FEATURES
	run-as-daemon false
	work-directory /opt/aerospike
	proto-fd-max 1024
}}

logging {{
	console {{
		context any info
	}}
}}

network {{
	tls {tls_name} {{
		protocols TLSv1.2,+TLSv1.3
		cert-file /opt/work/server.pem
		key-file /opt/work/server-key.pem
		ca-file /opt/work/ca.pem
	}}

	service {{
		address any
		port {port}
		access-address 127.0.0.1
		tls-port {tls_port}
		tls-name {tls_name}
		tls-authenticate-client any
	}}

	heartbeat {{
		mode mesh
		address any
		port 3002
		interval 100
		timeout 3
		connect-timeout-ms 100
	}}

	fabric {{
		port 3001
		address any
	}}

	info {{
		port 3003
		address any
	}}
}}

namespace test {{
	replication-factor 1
	default-ttl 0
	storage-engine memory {{
		data-size 1G
	}}
}}
"""


def build_rpm(docker, out_dir: str, labels: dict) -> str:
    """The el9 package, built as the release workflow builds it: this repo's install_deps.sh and build_packages in
    UBI 9.6. AQL_FIPS_RPM names one already built instead. Returns its file name in out_dir."""
    prebuilt = os.environ.get("AQL_FIPS_RPM")

    if prebuilt:
        shutil.copy(prebuilt, out_dir)
        return os.path.basename(prebuilt)

    # Each stage runs in its own bash: errexit is ignored in a function called on the left of ||.
    script = """
cp -a /aql-src /build && cd /build || exit 1
bash -c 'source .github/bin/install_deps.sh && install_deps_el9' >/out/deps.log 2>&1 ||
	{ echo "install_deps_el9 failed:"; tail -40 /out/deps.log; exit 1; }
bash -c '
	set -euo pipefail
	git config --global --add safe.directory "*"
	git submodule foreach --quiet --recursive "git clean -xfdq"
	rm -rf target pkg/target
	make -C toml clean >/dev/null
	export ENV_DISTRO=el9 BUILD_DISTRO=el9 PKG_VERSION=$(tr -d "[:space:]" < VERSION)
	source .github/bin/build_package.sh
	build_packages
' >/out/build.log 2>&1 || { echo "build_packages failed:"; tail -60 /out/build.log; exit 1; }
cp pkg/target/*.rpm /out/
"""
    builder = docker.containers.run(
        UBI_IMAGE,
        command=["bash", "-c", script],
        name="aql-fips-builder-{}".format(os.getpid()),
        detach=True,
        labels=labels,
        volumes={
            utils.absolute_path(".."): {"bind": "/aql-src", "mode": "ro"},
            out_dir: {"bind": "/out", "mode": "rw"},
        },
    )

    try:
        status = builder.wait(timeout=3600)
        logs = builder.logs().decode(errors="replace")
    finally:
        builder.remove(force=True)

    rpms = [f for f in os.listdir(out_dir) if f.endswith(".rpm")]

    if status["StatusCode"] != 0 or len(rpms) != 1:
        raise RuntimeError("building the el9 rpm failed:\n{}".format(logs[-6000:]))

    return rpms[0]


def remove_leftovers(client):
    for container in client.containers.list(all=True, filters={"label": OWNER_LABEL}):
        owner = int(container.labels[OWNER_LABEL])
        if owner == os.getpid() or not pid_alive(owner):
            container.remove(force=True)
    for network in client.networks.list(filters={"label": OWNER_LABEL}):
        owner = int(network.attrs["Labels"][OWNER_LABEL])
        if owner == os.getpid() or not pid_alive(owner):
            network.remove()


class FipsTest(unittest.TestCase):
    """aql's el9 package, installed on RHEL 9.6 and run with its OpenSSL forced into FIPS mode. The server is
    Enterprise Edition, not in FIPS mode: a FIPS-mode server needs the Federal Edition."""

    @classmethod
    def setUpClass(cls):
        feature_key()
        try:
            cls.start()
        except BaseException:
            cls.doClassCleanups()
            raise

    @classmethod
    def start(cls):
        docker = utils._get_docker_client()
        remove_leftovers(docker)
        labels = {OWNER_LABEL: str(os.getpid())}

        cls.dir = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.dir)
        os.chmod(cls.dir, 0o755)
        ca = make_ca(cls.dir, "ca")
        make_leaf(cls.dir, "server", ca, "DNS:" + TLS_NAME)
        make_leaf(cls.dir, PKI_USER, ca, "DNS:" + PKI_USER, usage="clientAuth")

        network = docker.networks.create("aql-fips-{}".format(os.getpid()), labels=labels)
        cls.addClassCleanup(network.remove)

        port = closed_port()
        write(
            os.path.join(cls.dir, "aerospike.conf"),
            SERVER_CONF.format(port=port, tls_port=TLS_PORT, tls_name=TLS_NAME),
        )
        # containers.create doesn't pull.
        try:
            docker.images.get(EE_IMAGE)
        except Exception:
            docker.images.pull(EE_IMAGE)
        server = docker.containers.create(
            EE_IMAGE,
            command="/usr/bin/asd --foreground --config-file /opt/work/aerospike.conf",
            name="aql-fips-server-{}".format(os.getpid()),
            ports={"{}/tcp".format(port): ("127.0.0.1", port)},
            volumes={cls.dir: {"bind": "/opt/work", "mode": "ro"}},
            labels=labels,
            environment={"FEATURES": feature_key()},
            network=network.name,
        )
        cls.addClassCleanup(server.remove, force=True)
        server.start()

        admin = admin_client(server, port)
        admin.admin_create_user(PKI_USER, "unused-" + PASSWORD, ["read-write"])
        admin.admin_create_user(PASSWORD_USER, PASSWORD, ["read-write"])
        admin.close()
        writer = aerospike.client(
            {"hosts": [("127.0.0.1", port)], "user": PASSWORD_USER, "password": PASSWORD}
        ).connect()
        # The user was given read-write just above.
        put_once_permitted(writer, ("test", "fips", "seed"), {"a": 7})
        writer.close()

        server.reload()
        server_ip = server.attrs["NetworkSettings"]["Networks"][network.name]["IPAddress"]

        rpm = cls.rpm = build_rpm(docker, cls.dir, labels)

        cls.client = docker.containers.run(
            UBI_IMAGE,
            command="sleep infinity",
            name="aql-fips-client-{}".format(os.getpid()),
            detach=True,
            labels=labels,
            network=network.name,
            volumes={cls.dir: {"bind": "/work", "mode": "ro"}},
        )
        cls.addClassCleanup(cls.client.remove, force=True)

        query = "rpm -q --qf '%{VERSION}' openssl-libs"
        cls.openssl_before = cls.run_in_client(query, fips=False)[1]
        rc, out = cls.run_in_client("dnf -y -q install /work/{} 2>&1".format(rpm), fips=False)
        if rc != 0:
            raise RuntimeError("installing {} failed:\n{}".format(rpm, out))
        cls.openssl_after = cls.run_in_client(query, fips=False)[1]

        # The PKI user's key, encrypted in the traditional PEM format and in PKCS#8.
        rc, out = cls.run_in_client(
            "openssl rsa -in /work/{user}-key.pem -aes256 -traditional -passout pass:{pw} -out /tmp/traditional.pem"
            " && openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256 -in /work/{user}-key.pem"
            " -passout pass:{pw} -out /tmp/pkcs8.pem".format(user=PKI_USER, pw=KEY_PASSWORD),
            fips=False,
        )
        if rc != 0:
            raise RuntimeError("encrypting the client key failed:\n{}".format(out))

        cls.tls = (
            "--no-config-file -h {}:{}:{} --tls-enable --tls-cafile /work/ca.pem --tls-certfile /work/{}.pem"
        ).format(server_ip, TLS_NAME, TLS_PORT, PKI_USER)

    @classmethod
    def run_in_client(cls, cmd: str, fips: bool = True) -> tuple[int, str]:
        result = cls.client.exec_run(["sh", "-c", cmd], environment=FIPS_ENV if fips else {})
        return result.exit_code, result.output.decode(errors="replace")

    def aql(self, args: str, fips: bool = True, key: str = "/work/{}-key.pem".format(PKI_USER)) -> tuple[int, str]:
        return self.run_in_client(
            'aql {} --tls-keyfile {} {} -c "{}" </dev/null'.format(self.tls, key, args, SELECT_SEED),
            fips=fips,
        )

    def test_forced_fips_mode_is_enforced(self):
        """Guards the other tests: the container's OpenSSL serves SHA-256 and refuses MD5."""
        self.assertEqual(self.run_in_client("openssl sha256 /dev/null")[0], 0)
        self.assertNotEqual(self.run_in_client("openssl md5 /dev/null")[0], 0)

    def test_the_package_installs_in_fips_mode(self):
        """setUpClass installs it without FIPS mode, where rpm can check MD5 file digests."""
        rc, out = self.run_in_client("rpm -U --replacepkgs /work/{} 2>&1".format(self.rpm))

        self.assertEqual(rc, 0, out)

    def test_installing_aql_leaves_openssl_at_the_floor(self):
        """The package accepts any OpenSSL 3, so it runs on the oldest one RHEL 9.6 ships."""
        self.assertEqual(self.openssl_before, OPENSSL_FLOOR)
        self.assertEqual(self.openssl_after, OPENSSL_FLOOR)

    def test_aql_is_the_installed_package(self):
        rc, out = self.run_in_client('rpm -qf --qf "%{NAME}" "$(readlink -f "$(command -v aql)")"', fips=False)

        self.assertEqual(rc, 0, out)
        self.assertEqual(out, "aerospike-aql")

    def test_aql_loads_the_container_openssl(self):
        rc, out = self.run_in_client('ldd "$(readlink -f "$(command -v aql)")"', fips=False)

        self.assertEqual(rc, 0, out)
        self.assertRegex(out, r"libssl\.so\.3 => /(usr/)?lib64/libssl\.so\.3")
        self.assertRegex(out, r"libcrypto\.so\.3 => /(usr/)?lib64/libcrypto\.so\.3")

    @parameterized.expand([("tls12", "TLSv1.2"), ("tls13", "TLSv1.3")])
    def test_pki_login_over_tls(self, _, protocols):
        rc, out = self.aql("--auth PKI --tls-protocols " + protocols)

        self.assertEqual(rc, 0, out)
        self.assertIn(SEED_ROW, out)

    def test_pki_login_with_a_user(self):
        """PKI sends no user or password. With a user, aql gave the C client 8.0.0 an empty password, which it
        refuses, so the login couldn't connect (TOOLS-4794)."""
        rc, out = self.aql("--auth PKI -U " + PKI_USER)

        self.assertEqual(rc, 0, out)
        self.assertNotIn("Enter Password", out)
        self.assertIn(SEED_ROW, out)

    def test_tls13_refuses_a_suite_fips_does_not_approve(self):
        rc, out = self.aql("--auth PKI --tls-protocols TLSv1.3 --tls-cipher-suite " + NON_FIPS_TLS13_SUITE)

        self.assertNotEqual(rc, 0, out)
        self.assertIn("no usable TLS 1.3 cipher suite", out)

    def test_the_same_tls13_suite_connects_without_fips_mode(self):
        """Guards the refusal above: the server itself accepts the suite. A list of only TLS 1.3 suites needs
        --tls-protocols TLSv1.3, or it's refused for naming no TLS 1.2 cipher."""
        rc, out = self.aql("--auth PKI --tls-protocols TLSv1.3 --tls-cipher-suite " + NON_FIPS_TLS13_SUITE, fips=False)

        self.assertEqual(rc, 0, out)
        self.assertIn(SEED_ROW, out)

    def test_password_login_to_a_server_outside_fips_mode(self):
        """Not a FIPS login. The C client hashes the password with bcrypt in its own code, outside OpenSSL
        (CLIENT-6023), and a server in FIPS mode refuses it. This checks only that FIPS mode on aql's host
        doesn't stop a password login to a server that takes one."""
        rc, out = self.aql("-U {} -P {}".format(PASSWORD_USER, PASSWORD))

        self.assertEqual(rc, 0, out)
        self.assertIn(SEED_ROW, out)

    def test_tls_refuses_a_cipher_fips_does_not_approve(self):
        rc, out = self.aql(
            "--auth PKI --tls-protocols TLSv1.2 --tls-cipher-suite " + NON_FIPS_CIPHER
        )

        self.assertNotEqual(rc, 0, out)
        self.assertIn("no compatible cipher found", out)

    def test_the_same_cipher_connects_without_fips_mode(self):
        """Guards the refusal above: the server itself accepts the cipher."""
        rc, out = self.aql(
            "--auth PKI --tls-protocols TLSv1.2 --tls-cipher-suite " + NON_FIPS_CIPHER, fips=False
        )

        self.assertEqual(rc, 0, out)
        self.assertIn(SEED_ROW, out)

    def test_pkcs8_encrypted_key_loads(self):
        """PKCS#8 with PBKDF2 and AES is FIPS-approved."""
        rc, out = self.aql("--auth PKI --tls-keyfile-password " + KEY_PASSWORD, key="/tmp/pkcs8.pem")

        self.assertEqual(rc, 0, out)
        self.assertIn(SEED_ROW, out)

    def test_traditional_encrypted_key_is_refused(self):
        """The traditional PEM encryption derives the key with MD5, which FIPS mode refuses."""
        rc, out = self.aql("--auth PKI --tls-keyfile-password " + KEY_PASSWORD, key="/tmp/traditional.pem")

        self.assertNotEqual(rc, 0, out)
        self.assertNotIn(SEED_ROW, out)
        self.assertIn("unsupported", out)

    def test_the_same_traditional_key_loads_without_fips_mode(self):
        """Guards the refusal above: the key and its password are good."""
        rc, out = self.aql(
            "--auth PKI --tls-keyfile-password " + KEY_PASSWORD, fips=False, key="/tmp/traditional.pem"
        )

        self.assertEqual(rc, 0, out)
        self.assertIn(SEED_ROW, out)


if __name__ == "__main__":
    unittest.main()
