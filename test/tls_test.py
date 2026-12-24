# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

"""aql over TLS 1.3 and TLS 1.2 (TOOLS-4722).

Aerospike Database Community Edition has no TLS, so each node is Enterprise Edition 8.2.1, a single node with the
evaluation feature key its image carries. One allows only TLS 1.3, the other only TLS 1.2, so a connection to
either shows which version aql used.
"""

import os
import shutil
import socket
import ssl
import tempfile
import time
import unittest

from parameterized import parameterized

import utils
from secret_agent_test import make_ca, make_leaf, write

# 8.2.1.0, the first release with TLS 1.3.
EE_IMAGE = "aerospike/aerospike-server-enterprise@sha256:62ff78b0d89f1a479ddec88361d053c4947ca735566ec98fbd9b682aa4c5eb9d"
TLS_NAME = "aql-tls"
TLS_PORT = "4333/tcp"
SERVER_DIR = "/opt/aql-tls"
SHOW_NAMESPACES = "show namespaces"
NAMESPACE_ROW = '| "test"'


def server_conf(protocols: str) -> str:
    return """service {{
	cluster-name aql-tls
}}

logging {{
	console {{
		context any info
	}}
}}

network {{
	tls {name} {{
		protocols {protocols}
		cert-file {dir}/server.pem
		key-file {dir}/server-key.pem
	}}

	service {{
		address any
		port 3000
		tls-address any
		tls-port 4333
		tls-name {name}
		tls-authenticate-client false
	}}

	heartbeat {{
		mode mesh
		address local
		port 3002
		interval 150
		timeout 10
	}}

	fabric {{
		address local
		port 3001
	}}
}}

namespace test {{
	replication-factor 1
	storage-engine memory {{
		data-size 1G
	}}
}}
""".format(name=TLS_NAME, protocols=protocols, dir=SERVER_DIR)


def wait_for_tls(container, port: int, timeout: float = 60):
    # The port proxy accepts a TCP connect before the server listens, so wait for a handshake. It only shows
    # that the server is up: Python's strict X.509 checks would refuse these test certificates, and aql's own
    # connections check them.
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    deadline = time.time() + timeout

    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2) as raw:
                with ctx.wrap_socket(raw):
                    return
        except (OSError, ssl.SSLError):
            time.sleep(0.5)

    raise RuntimeError("no TLS on port {}:\n{}".format(port, container.logs().decode(errors="replace")))


def start_server(test_cls, dir: str, name: str, protocols: str) -> int:
    write(os.path.join(dir, name + ".conf"), server_conf(protocols))
    client = utils._get_docker_client()
    container = client.containers.run(
        EE_IMAGE,
        command="asd --foreground --config-file {}/{}.conf".format(SERVER_DIR, name),
        name="aql-test-tls-{}-{}".format(name, os.getpid()),
        ports={TLS_PORT: ("127.0.0.1", None)},
        volumes={dir: {"bind": SERVER_DIR, "mode": "ro"}},
        detach=True,
    )
    test_cls.addClassCleanup(container.remove, force=True)

    deadline = time.time() + 30
    while True:
        container.reload()
        bindings = (container.attrs["NetworkSettings"]["Ports"] or {}).get(TLS_PORT)
        if bindings:
            port = int(bindings[0]["HostPort"])
            break
        if time.time() > deadline:
            raise RuntimeError("server container {} has no port binding".format(container.name))
        time.sleep(0.2)

    wait_for_tls(container, port)
    return port


class TlsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.dir)
        # The server runs as a user other than the owner.
        os.chmod(cls.dir, 0o755)
        cls.ca = make_ca(cls.dir, "ca")
        make_leaf(cls.dir, "server", cls.ca, "DNS:" + TLS_NAME)
        cls.tls13_port = start_server(cls, cls.dir, "tls13", "TLSv1.3")
        cls.tls12_port = start_server(cls, cls.dir, "tls12", "TLSv1.2")

    def aql(self, port: int, args=(), config=None) -> tuple[int, str]:
        conf = ["--only-config-file", config] if config else ["--no-config-file"]
        out = utils.run_aql(
            conf
            + ["-h", "127.0.0.1:{}:{}".format(TLS_NAME, port), "--tls-enable", "--tls-cafile", self.ca]
            + list(args)
            + ["-c", SHOW_NAMESPACES],
            timeout=30,
        )
        return out.returncode, utils.output(out)

    def assert_connected(self, rc: int, out: str):
        self.assertEqual(rc, 0, out)
        self.assertIn(NAMESPACE_ROW, out)

    def assert_refused(self, rc: int, out: str):
        """No TLS version in common: the server answers the handshake with a protocol version alert."""
        self.assertNotEqual(rc, 0, out)
        self.assertNotIn(NAMESPACE_ROW, out)
        self.assertIn("SSL_connect failed: ", out)
        self.assertIn("alert protocol version", out)
        self.assertIn("Error -10: Failed to connect", out)

    def test_default_uses_tls13(self):
        """With its default TLS options, aql connects to a node that allows only TLS 1.3 (TOOLS-4722)."""
        self.assert_connected(*self.aql(self.tls13_port))

    def test_default_uses_tls12_on_a_server_without_tls13(self):
        self.assert_connected(*self.aql(self.tls12_port))

    @parameterized.expand(
        [
            ("tls12_and_13", "TLSv1.2,+TLSv1.3"),
            ("spaces", "-all +TLSv1.2 +TLSv1.3"),
            ("all", "all"),
        ]
    )
    def test_tls12_and_tls13_connect_to_either_server(self, _, protocols):
        for port in (self.tls13_port, self.tls12_port):
            self.assert_connected(*self.aql(port, ["--tls-protocols", protocols]))

    @parameterized.expand([("tls13", "TLSv1.3", "tls12_port"), ("tls12", "TLSv1.2", "tls13_port")])
    def test_one_version_is_refused_by_a_server_without_it(self, _, protocols, port):
        """A client that allows only one version fails with a TLS protocol error (TOOLS-4722)."""
        self.assert_refused(*self.aql(getattr(self, port), ["--tls-protocols", protocols]))

    def test_config_file_protocols_apply(self):
        config = os.path.join(self.dir, "astools.conf")
        write(config, '[cluster]\ntls-protocols = "TLSv1.3"\n')

        self.assert_connected(*self.aql(self.tls13_port, config=config))
        self.assert_refused(*self.aql(self.tls12_port, config=config))

    @parameterized.expand([("aes_256", "TLS_AES_256_GCM_SHA384"), ("aes_128", "TLS_AES_128_GCM_SHA256")])
    def test_tls13_cipher_suite(self, _, suite):
        """The server takes both suites, so connecting alone doesn't show the option applied: -v shows the client's
        cipher list, which holds only the suite named."""
        rc, out = self.aql(self.tls13_port, ["-v", "--tls-protocols", "TLSv1.3", "--tls-cipher-suite", suite])
        other = ({"TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"} - {suite}).pop()

        self.assert_connected(rc, out)
        self.assertNotIn("WARN", out)
        self.assertIn("cipher 1: " + suite, out)
        self.assertNotIn(other, out)

    def test_cipher_suite_without_tls13_names_warns(self):
        """A cipher list written for TLS 1.2 still connects over TLS 1.3, on OpenSSL's default suites."""
        rc, out = self.aql(self.tls13_port, ["--tls-cipher-suite", "ECDHE-RSA-AES256-GCM-SHA384"])

        self.assert_connected(rc, out)
        self.assertIn("TLS cipher_suite names no TLS 1.3 suite", out)

    def test_deprecated_version_warns(self):
        rc, out = self.aql(self.tls12_port, ["--tls-protocols", "TLSv1.1,+TLSv1.2"])

        self.assert_connected(rc, out)
        self.assertIn("TLS protocols 'TLSv1.1,+TLSv1.2' name TLSv1.1, which is deprecated", out)

    def test_help_describes_protocols(self):
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn(
            " --tls-protocols=TLS_PROTOCOLS\n"
            "                      TLS versions to offer: TLSv1, TLSv1.1, TLSv1.2, TLSv1.3,\n"
            "                      or all (TLS 1.0 to 1.3), separated by commas or spaces.\n",
            out,
        )
        self.assertIn("                      Default: TLSv1.2,+TLSv1.3\n", out)
        self.assertNotIn("asadm", out)
