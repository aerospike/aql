# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

"""JSON output of maps whose keys aren't all strings (TOOLS-4614), and names that need a backslash (TOOLS-4794).

JSON names are strings, so aql names a key that isn't one by its text: an integer in decimal, and a blob as
BLOB(<hex>) with every byte, whatever BLOB_LIMIT is. A map with two keys of the same text, such as 7 and "7", is an
array of [key, value] pairs instead, which keeps both.

A name that starts with $ gets a backslash in JSON, apart from aql's {"$blob": ...} forms, and a bin named PK is \\PK
in every mode, apart from the record's key.
"""

import json
import re
import time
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
    "long_bytes_key": {bytes(range(40)): "long"},
    "dollar_keys": {"$blob": "not a blob", "\\x": "backslash", "a$": 1},
}

# Bins whose names start with $ or a backslash (TOOLS-4794).
ESCAPED_BINS = {"$blob": "not a blob", "\\b": 2, "c$": 3}

# Doubles, which jansson writes as %.17g, as 0.10000000000000001 for 0.1 (TOOLS-4794).
DOUBLES = {
    "d": 0.1,
    "l": [0.1, 1.5, 100.0, 1e-05, 1e17, 123456789.125, -2.5e-300],
    "m": {"a": 0.1},
    "s": "0.10000000000000001",
}
POINT = {"type": "Point", "coordinates": [123.4, -56.7]}

# A record whose key is stored, with a bin named PK and one named \\PK (TOOLS-4794).
PK_BINS = {"PK": "a bin", "\\PK": "b", "x": 1}

# A map whose keys collide at every level, 30 levels deep: {7: "x", "7": {7: "x", "7": ...}}.
COLLIDED_DEPTH = 30
COLLIDED = "bottom"

for _ in range(COLLIDED_DEPTH):
    COLLIDED = {7: "x", "7": COLLIDED}


class JsonMapKeyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ips = utils.run_containers(SET_NAME, 1, version=utils.AEROSPIKE_VERSION)
        cls.addClassCleanup(lambda: utils.shutdown_containers(SET_NAME))
        utils.create_client((cls.ips[0], utils.PORT))

        for pk, value in MAPS.items():
            utils.as_client.put(("test", SET_NAME, pk), {"m": value}, policy={"key": aerospike.POLICY_KEY_SEND})

        utils.as_client.put(("test", SET_NAME, "escaped_bins"), ESCAPED_BINS, policy={"key": aerospike.POLICY_KEY_SEND})
        utils.as_client.put(("test", SET_NAME, "pk_bins"), PK_BINS, policy={"key": aerospike.POLICY_KEY_SEND})
        utils.as_client.put(("test", SET_NAME, "doubles"), dict(DOUBLES, g=aerospike.GeoJSON(POINT)),
                            policy={"key": aerospike.POLICY_KEY_SEND})

        try:
            utils.as_client.put(("test", SET_NAME, "collided"), {"m": COLLIDED}, policy={"key": aerospike.POLICY_KEY_SEND})
            cls.collided_stored = True
        except aerospike.exception.AerospikeError:
            cls.collided_stored = False

    def select(self, pk: str, mode: str, args=()) -> str:
        out = utils.run_aql(
            [
                "-h", self.ips[0], "-p", str(utils.PORT), "--no-config-file", "-o", mode,
                "-c", "select m from test.{} where PK = '{}'".format(SET_NAME, pk),
            ] + list(args),
            timeout=30,
        )
        self.assertEqual(out.returncode, 0, out.stderr.decode(errors="replace"))
        return out.stdout.decode()

    def json_bin(self, pk: str, args=()):
        out = self.select(pk, "json", args)
        records = json.loads(out[out.index("["):])[0]
        self.assertEqual(len(records), 1, out)
        return records[0]["m"]

    def test_integer_keys_are_named_in_decimal(self):
        """Every entry was lost: the walk over the map stopped at the first key that wasn't a string."""
        self.assertEqual(self.json_bin("int_keys"), {"7": 80048, "8": 78348, "12": 77999})

    def test_mixed_keys_keep_every_entry(self):
        """The server orders integer keys first, so the string keys were lost too."""
        self.assertEqual(self.json_bin("mixed_keys"), {"2": "two", "a": 1, "c": 3})

    def test_bytes_key_is_named_by_its_bytes(self):
        """As BLOB(01FF), so it can't be named as another blob key is (TOOLS-4763)."""
        self.assertEqual(self.json_bin("bytes_key"), {"BLOB(01FF)": "blob"})

    def test_nested_map(self):
        self.assertEqual(self.json_bin("nested"), {"outer": {"3": "three", "s": "x"}})

    def test_map_in_a_list(self):
        self.assertEqual(self.json_bin("in_list"), [{"1": "one"}])

    def test_keys_with_the_same_text_are_pairs(self):
        self.assertCountEqual(self.json_bin("same_text"), [[7, "int seven"], ["7", "string seven"]])

    def test_string_keys_are_unchanged(self):
        self.assertEqual(self.json_bin("string_keys"), {"a": 1, "b": {"c": 2}})

    def test_long_bytes_key_has_every_byte(self):
        """The name has every byte whatever BLOB_LIMIT is, unlike a blob in raw output (TOOLS-4794)."""
        name = "BLOB({})".format(bytes(range(40)).hex().upper())
        self.assertEqual(self.json_bin("long_bytes_key", ["--blob-limit", "1"]), {name: "long"})

    def test_keys_that_collide_at_every_level(self):
        """Each value was converted twice on a collision, so 30 levels took 2^31 conversions (TOOLS-4794)."""
        if not self.collided_stored:
            self.skipTest("the server refuses a map nested {} levels deep".format(COLLIDED_DEPTH))

        start = time.time()
        value = self.json_bin("collided")
        self.assertLess(time.time() - start, 30)

        for _ in range(COLLIDED_DEPTH):
            pairs = dict((json.dumps(k), v) for k, v in value)
            self.assertEqual(pairs["7"], "x")
            value = pairs['"7"']

        self.assertEqual(value, "bottom")

    def test_keys_that_start_with_dollar_get_a_backslash(self):
        """{"$blob": "not a blob"} read as a blob. A key that starts with a backslash gets another, so \\$blob stays
        apart from it (TOOLS-4794)."""
        self.assertEqual(self.json_bin("dollar_keys"), {"\\$blob": "not a blob", "\\\\x": "backslash", "a$": 1})

    def run_select(self, mode: str, command: str) -> str:
        out = utils.run_aql(
            ["-h", self.ips[0], "-p", str(utils.PORT), "--no-config-file", "-o", mode, "-c", command], timeout=30
        )
        self.assertEqual(out.returncode, 0, out.stderr.decode(errors="replace"))
        return out.stdout.decode()

    def json_record(self, command: str) -> dict:
        return utils.json_documents(self.run_select("json", command))[-1][0][0]

    def table_header(self, command: str) -> list:
        out = self.run_select("table", command)
        header = next(line for line in out.splitlines() if line.startswith("| "))
        return [name.strip() for name in header.strip().strip("|").split("|")]

    def test_bins_that_start_with_dollar_get_a_backslash(self):
        record = self.json_record("select * from test.{} where PK = 'escaped_bins'".format(SET_NAME))
        self.assertEqual(record, {"PK": "escaped_bins", "\\$blob": "not a blob", "\\\\b": 2, "c$": 3})

    def test_bin_named_pk_in_json(self):
        """The bin replaced the record's key (TOOLS-4794)."""
        record = self.json_record("select * from test.{} where PK = 'pk_bins'".format(SET_NAME))
        self.assertEqual(record, {"PK": "pk_bins", "\\PK": "a bin", "\\\\PK": "b", "x": 1})

    def test_bin_named_pk_in_json_with_metadata(self):
        record = self.json_record("set record_print_metadata true; select * from test.{} where PK = 'pk_bins'"
                                  .format(SET_NAME))
        self.assertEqual(record["PK"], "pk_bins")
        self.assertEqual(record["bins"], {"\\PK": "a bin", "\\\\PK": "b", "x": 1})

    def test_bin_named_pk_in_a_table(self):
        """The bin's value went in the key's column (TOOLS-4794)."""
        out = self.run_select("table", "select * from test.{} where PK = 'pk_bins'".format(SET_NAME))
        header = self.table_header("select * from test.{} where PK = 'pk_bins'".format(SET_NAME))
        self.assertCountEqual(header, ["PK", "\\PK", "\\\\PK", "x"])
        row = next(line for line in out.splitlines() if '"pk_bins"' in line)
        cells = [cell.strip() for cell in row.strip().strip("|").split("|")]
        self.assertEqual(dict(zip(header, cells)), {"PK": '"pk_bins"', "\\PK": '"a bin"', "\\\\PK": '"b"', "x": "1"})

    def test_bin_named_pk_in_a_selected_list(self):
        """A bin list names its columns before any record comes: PK named the key's column."""
        header = self.table_header("select PK, x from test.{} where PK = 'pk_bins'".format(SET_NAME))
        self.assertEqual(header, ["\\PK", "x", "PK"])

    def test_bin_named_pk_in_raw_output(self):
        out = self.run_select("raw", "select * from test.{} where PK = 'pk_bins'".format(SET_NAME))
        self.assertIn('\nPK: "pk_bins"\n', "\n" + out)
        self.assertIn('\n\\PK: "a bin"\n', out)
        self.assertIn('\n\\\\PK: "b"\n', out)

    def test_doubles_are_shortest(self):
        """A double was written as %.17g: 0.1 as 0.10000000000000001, and GeoJSON's 123.4 as 123.40000000000001.
        A string that looks like a number is kept as it is (TOOLS-4794)."""
        out = self.run_select("json", "select * from test.{} where PK = 'doubles'".format(SET_NAME))
        text = re.sub(r"\s+", "", out)

        self.assertRegex(text, r'"d":0\.1[,}]')
        self.assertIn('"l":[0.1,1.5,100.0,1e-5,1e17,123456789.125,-2.5e-300]', text)
        self.assertIn('"m":{"a":0.1}', text)
        self.assertIn('"s":"0.10000000000000001"', text)
        self.assertIn('"coordinates":[123.4,-56.7]', text)

        record = utils.json_documents(out)[-1][0][0]
        self.assertEqual({k: record[k] for k in DOUBLES}, DOUBLES)
        self.assertEqual(record["g"], {"$geojson": POINT})

    def test_raw_output_is_unchanged(self):
        self.assertIn("MAP('{7:80048, 8:78348, 12:77999}')", self.select("int_keys", "raw"))
