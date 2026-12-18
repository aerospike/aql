"""Vector bins in table, raw and JSON output (TOOLS-4764).

Database 8.2.1 added vector bins, and no Community Edition 8.2.1 image is published yet, so the server is Enterprise
Edition 8.2.1, with the evaluation feature key its image carries. The Python client can't write a vector, so a Lua
UDF stores the vector's bytes with the vector type, and the server checks them as it does a client's vector.
"""

import os
import shutil
import struct
import tempfile
import time
import unittest

import aerospike
from parameterized import parameterized

import utils
from secret_agent_test import write
from tls_test import EE_IMAGE

SERVER_DIR = "/opt/aql-vector"
SERVICE_PORT = "3000/tcp"
NS = "test"
SET = "vectors"

SERVER_CONF = """service {
	cluster-name aql-vector
}

logging {
	console {
		context any info
	}
}

network {
	service {
		address any
		port 3000
	}

	heartbeat {
		mode mesh
		address local
		port 3002
		interval 150
		timeout 10
	}

	fabric {
		address local
		port 3001
	}
}

namespace test {
	replication-factor 1
	storage-engine memory {
		data-size 1G
	}
}
"""

# The element types: the code in a vector's header, and the struct format of an element.
ELEMENT_TYPES = {"float16": (0x01, "e"), "int32": (0x02, "i"), "float32": (0x03, "f"), "float64": (0x04, "d")}

FLOAT32 = [0.12, -0.5, 0.0331, 0.87, 0.002, -1.25, 0.5, 0.75, 100.0, 3.0]
VECTORS = {
    "f32": ("float32", FLOAT32),
    "i32": ("int32", [1, -2, 3]),
    "f64": ("float64", [0.1, 1e-07, 123456789.125]),
    "f16": ("float16", [0.1, 1.5, -2.0]),
}


def vector_bytes(element_type: str, values: list) -> bytes:
    """A vector as the server stores it: version 1, the element type, the dimensions, then each element, all
    little-endian."""
    code, fmt = ELEMENT_TYPES[element_type]
    return struct.pack("<BBI", 1, code, len(values)) + struct.pack("<{}{}".format(len(values), fmt), *values)


def stored_values(element_type: str, values: list) -> list:
    """The values as the vector holds them: a float16 or float32 is the nearest of its type."""
    fmt = ELEMENT_TYPES[element_type][1]
    return list(struct.unpack("<{}{}".format(len(values), fmt), struct.pack("<{}{}".format(len(values), fmt), *values)))


class VectorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.dir)
        # The server runs as a user other than the owner.
        os.chmod(cls.dir, 0o755)
        write(os.path.join(cls.dir, "aerospike.conf"), SERVER_CONF)

        container = utils._get_docker_client().containers.run(
            EE_IMAGE,
            command="asd --foreground --config-file {}/aerospike.conf".format(SERVER_DIR),
            name="aql-test-vector-{}".format(os.getpid()),
            ports={SERVICE_PORT: ("127.0.0.1", None)},
            volumes={cls.dir: {"bind": SERVER_DIR, "mode": "ro"}},
            detach=True,
        )
        cls.addClassCleanup(container.remove, force=True)
        cls.port = cls.wait_for_port(container)
        cls.client = cls.connect()
        cls.addClassCleanup(cls.client.close)

        cls.client.udf_put(utils.absolute_path("lua", "blobs.lua"))
        cls.wait_for_udf("blobs.lua")

        for key, (element_type, values) in VECTORS.items():
            cls.client.put((NS, SET, key), {"n": 1})
            cls.client.apply((NS, SET, key), "blobs", "typed", ["v", vector_bytes(element_type, values).hex(), 16])

    @classmethod
    def wait_for_port(cls, container) -> int:
        deadline = time.time() + 30

        while time.time() < deadline:
            container.reload()
            bindings = (container.attrs["NetworkSettings"]["Ports"] or {}).get(SERVICE_PORT)

            if bindings:
                return int(bindings[0]["HostPort"])

            time.sleep(0.2)

        raise RuntimeError("server container {} has no port binding".format(container.name))

    @classmethod
    def connect(cls):
        deadline = time.time() + 60

        while True:
            try:
                # udf_put() copies a module into the client's Lua user path, which is the working directory
                # unless set: keep the copy in this test's directory.
                return aerospike.client({"hosts": [("127.0.0.1", cls.port)], "lua": {"user_path": cls.dir}}).connect()
            except aerospike.exception.AerospikeError:
                if time.time() > deadline:
                    raise

                time.sleep(0.5)

    @classmethod
    def wait_for_udf(cls, name: str):
        deadline = time.time() + 30

        while not any(module["name"] == name for module in cls.client.udf_list()):
            if time.time() > deadline:
                raise RuntimeError("UDF module {} wasn't registered".format(name))

            time.sleep(0.2)

    def aql(self, commands: str, args=()) -> str:
        out = utils.run_aql(["--no-config-file", "-h", "127.0.0.1", "-p", str(self.port)] + list(args)
                            + ["-c", commands], timeout=60)
        return out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

    def raw(self, key: str, settings: str = "") -> str:
        return self.aql("{}select v from test.{} where pk = '{}'".format(settings, SET, key), ["-o", "raw"])

    def test_the_server_stored_a_vector(self):
        """The server checks a vector's bytes and refuses a malformed one, so these are vectors to it."""
        self.assertIn("v: VECTOR(", self.raw("f32"))

    @parameterized.expand(
        [
            ("float32", "f32", "VECTOR(float32[10]: 0.12, -0.5, 0.0331, 0.87, 0.002, -1.25, 0.5, 0.75, 100, 3)"),
            ("int32", "i32", "VECTOR(int32[3]: 1, -2, 3)"),
            ("float64", "f64", "VECTOR(float64[3]: 0.1, 1e-07, 123456789.125)"),
            # The float16 nearest 0.1 is 0.0999755859375, which 0.1 reads back as.
            ("float16", "f16", "VECTOR(float16[3]: 0.1, 1.5, -2)"),
        ]
    )
    def test_every_value(self, _, key, expected):
        """Each value in the shortest text that reads back as the same value of its type: 0.12 for the float32
        nearest 0.12, not 0.119999997."""
        self.assertIn("v: {}\n".format(expected), self.raw(key))

    def test_cut_short(self):
        """32 bytes hold 8 float32 values."""
        self.assertIn("v: VECTOR(float32[10]: 0.12, -0.5, 0.0331, 0.87, 0.002, -1.25, 0.5, 0.75, ...)\n",
                      self.raw("f32", "set blob_limit 32; "))

    def test_at_least_one_value(self):
        self.assertIn("v: VECTOR(float64[3]: 0.1, ...)\n", self.raw("f64", "set blob_limit 1; "))

    def test_without_types(self):
        self.assertIn("v: [1, -2, 3]\n", self.raw("i32", "set output_types false; "))
        self.assertIn("v: [0.12, -0.5, ...]\n", self.raw("f32", "set output_types false; set blob_limit 8; "))

    def test_table(self):
        self.assertIn("| VECTOR(int32[3]: 1, -2, 3) |", self.aql("select v from test.{} where pk = 'i32'".format(SET)))

    @parameterized.expand([(key,) for key in VECTORS])
    def test_json(self, key):
        """Every value, whatever BLOB_LIMIT is: an int32 as an integer, a float as the double that holds it."""
        element_type, values = VECTORS[key]
        out = self.aql("select v from test.{} where pk = '{}'".format(SET, key), ["-o", "json", "--blob-limit", "4"])

        self.assertEqual(utils.json_documents(out)[-1][0][0]["v"],
                         {"$vector": stored_values(element_type, values), "type": element_type})
