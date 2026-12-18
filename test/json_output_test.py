"""JSON output of maps whose keys aren't all strings (TOOLS-4614).

JSON names are strings, so aql names a key that isn't one by its text, as raw output prints it. A map with two
keys of the same text, such as 7 and "7", is an array of [key, value] pairs instead, which keeps both.
"""

import json
import unittest

import aerospike

import utils

SET_NAME = "json-map-keys"

MAPS = {
    "int_keys": {7: 80048, 8: 78348, 12: 77999},
    "mixed_keys": {"a": 1, 2: "two", "c": 3},
    "bytes_key": {b"\x01\xff": "blob"},
    "nested": {"outer": {3: "three", "s": "x"}},
    "in_list": [{1: "one"}],
    "same_text": {7: "int seven", "7": "string seven"},
    "string_keys": {"a": 1, "b": {"c": 2}},
}


class JsonMapKeyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ips = utils.run_containers(SET_NAME, 1, version=utils.AEROSPIKE_VERSION)
        cls.addClassCleanup(lambda: utils.shutdown_containers(SET_NAME))
        utils.create_client((cls.ips[0], utils.PORT))

        for pk, value in MAPS.items():
            utils.as_client.put(("test", SET_NAME, pk), {"m": value}, policy={"key": aerospike.POLICY_KEY_SEND})

    def select(self, pk: str, mode: str) -> str:
        out = utils.run_aql(
            [
                "-h", self.ips[0], "-p", str(utils.PORT), "--no-config-file", "-o", mode,
                "-c", "select m from test.{} where PK = '{}'".format(SET_NAME, pk),
            ]
        )
        self.assertEqual(out.returncode, 0, out.stderr.decode(errors="replace"))
        return out.stdout.decode()

    def json_bin(self, pk: str):
        out = self.select(pk, "json")
        records = json.loads(out[out.index("["):])[0]
        self.assertEqual(len(records), 1, out)
        return records[0]["m"]

    def test_integer_keys_are_named_in_decimal(self):
        """Every entry was lost: the walk over the map stopped at the first key that wasn't a string."""
        self.assertEqual(self.json_bin("int_keys"), {"7": 80048, "8": 78348, "12": 77999})

    def test_mixed_keys_keep_every_entry(self):
        """The server orders integer keys first, so the string keys were lost too."""
        self.assertEqual(self.json_bin("mixed_keys"), {"2": "two", "a": 1, "c": 3})

    def test_bytes_key_is_named_as_aql_prints_it(self):
        """As BLOB(01FF), so it can't be named as a string key is (TOOLS-4763)."""
        self.assertEqual(self.json_bin("bytes_key"), {"BLOB(01FF)": "blob"})

    def test_nested_map(self):
        self.assertEqual(self.json_bin("nested"), {"outer": {"3": "three", "s": "x"}})

    def test_map_in_a_list(self):
        self.assertEqual(self.json_bin("in_list"), [{"1": "one"}])

    def test_keys_with_the_same_text_are_pairs(self):
        self.assertCountEqual(self.json_bin("same_text"), [[7, "int seven"], ["7", "string seven"]])

    def test_string_keys_are_unchanged(self):
        self.assertEqual(self.json_bin("string_keys"), {"a": 1, "b": {"c": 2}})

    def test_raw_output_is_unchanged(self):
        self.assertIn("MAP('{7:80048, 8:78348, 12:77999}')", self.select("int_keys", "raw"))
