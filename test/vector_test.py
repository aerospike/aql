"""Vector bins in table, raw and JSON output (TOOLS-4764).

Database 8.2.1 added vector bins. The suite starts the server with utils.run_containers, so it runs against the
AEROSPIKE_VERSION each matrix job names, and skips a server older than 8.2.1. The Python client can't write a vector,
so a Lua UDF stores the vector's bytes with the vector type, and the server checks them as it does a client's
vector.
"""

import re
import struct
import time
import unittest

import aerospike
from parameterized import parameterized

import utils

NS = "test"
SET = "vectors"

# The element types: the code in a vector's header, and the struct format of an element.
ELEMENT_TYPES = {"float16": (0x01, "e"), "int32": (0x02, "i"), "float32": (0x03, "f"), "float64": (0x04, "d")}

FLOAT32 = [0.12, -0.5, 0.0331, 0.87, 0.002, -1.25, 0.5, 0.75, 100.0, 3.0]
VECTORS = {
    "f32": ("float32", FLOAT32),
    "i32": ("int32", [1, -2, 3]),
    "f64": ("float64", [0.1, 1e-07, 123456789.125]),
    "f16": ("float16", [0.1, 1.5, -2.0]),
    # From 1 to 1e17, a value is written in full, from its shortest text's digits: its exact value has others
    # (TOOLS-4794). 2^55 is 36028797018963968 exactly, and 3.602879701896397e+16 at its shortest.
    "big32": ("float32", [3e10, 1e11, 1e16, 1e17]),
    "big16": ("float16", [33000.0]),
    "big64": ("float64", [2.0**55]),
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
        utils.run_containers(utils.SET_NAME, 1, version=utils.AEROSPIKE_VERSION)
        cls.addClassCleanup(lambda: utils.shutdown_containers(utils.SET_NAME))
        utils.create_client()

        if utils.server_version() < (8, 2, 1):
            raise unittest.SkipTest("Database 8.2.1 added vector bins")

        cls.client = utils.as_client
        cls.port = utils.PORT
        out = utils.run_aql(["--no-config-file", "-h", utils.SERVER_IP, "-p", str(cls.port), "-c",
                             "register module '{}'".format(utils.absolute_path("lua", "blobs.lua"))], timeout=60)

        if b"1 module added" not in out.stdout:
            raise RuntimeError("blobs.lua wasn't registered: " + out.stderr.decode(errors="replace"))

        cls.wait_for_udf("blobs.lua")

        for key, (element_type, values) in VECTORS.items():
            cls.client.put((NS, SET, key), {"n": 1})
            cls.client.apply((NS, SET, key), "blobs", "typed", ["v", vector_bytes(element_type, values).hex(), 16])

    @classmethod
    def wait_for_udf(cls, name: str):
        deadline = time.time() + 30

        while not any(module["name"] == name for module in cls.client.udf_list()):
            if time.time() > deadline:
                raise RuntimeError("UDF module {} wasn't registered".format(name))

            time.sleep(0.2)

    def aql(self, commands: str, args=()) -> str:
        out = utils.run_aql(["--no-config-file", "-h", utils.SERVER_IP, "-p", str(self.port)] + list(args)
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
            # The float32 nearest 3e10 is 30000001024, which printed as such (TOOLS-4794). 1e17 is past 1e17's
            # cut-off for writing in full.
            ("float32_large", "big32", "VECTOR(float32[4]: 30000000000, 100000000000, 10000000000000000, 1e+17)"),
            # The float16 nearest 33000 is 32992.
            ("float16_large", "big16", "VECTOR(float16[1]: 33000)"),
            ("float64_large", "big64", "VECTOR(float64[1]: 36028797018963970)"),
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
        """Every value, whatever BLOB_LIMIT is: an int32 as an integer, and a float as the shortest number that
        reads back as the same value of its type."""
        element_type, values = VECTORS[key]
        out = self.aql("select v from test.{} where pk = '{}'".format(SET, key), ["-o", "json", "--blob-limit", "4"])
        vector = utils.json_documents(out)[-1][0][0]["v"]

        self.assertEqual(sorted(vector), ["$vector", "type"])
        self.assertEqual(vector["type"], element_type)
        self.assertEqual(stored_values(element_type, vector["$vector"]), stored_values(element_type, values))

    def test_json_floats_are_shortest(self):
        """A float32 was the double that holds it: 0.11999999731779099 for the float32 nearest 0.12. It's now
        written as table output shows it (TOOLS-4794)."""
        out = self.aql("select v from test.{} where pk = 'f32'".format(SET), ["-o", "json"])
        self.assertIn('"$vector":[0.12,-0.5,0.0331,0.87,0.002,-1.25,0.5,0.75,100.0,3.0]', re.sub(r"\s+", "", out))
