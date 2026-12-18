"""Commands, values, settings and output modes that no other suite ran (TOOLS-4760): EXPLAIN, SHOW BINS, typed values,
geospatial and collection index queries, GET, SET and RESET, command files, the output modes, the interactive prompt
and the config file options that need a server to show. CI runs this suite against each supported server version."""

import base64
import json
import os
import pty
import select
import shutil
import struct
import subprocess
import tempfile
import time
import unittest

import aerospike
from aerospike_helpers.operations import hll_operations
from parameterized import parameterized

import utils

NS = "test"
SERVER = ["--no-config-file", "-h", utils.SERVER_IP, "-p", str(utils.PORT)]
POLYGON = '{"type": "Polygon", "coordinates": [[[0, 0], [0, 10], [10, 10], [10, 0], [0, 0]]]}'


def setUpModule():
    utils.run_containers(utils.SET_NAME, 1, version=utils.AEROSPIKE_VERSION)
    utils.create_client()


def tearDownModule():
    utils.shutdown_containers(utils.SET_NAME)


def aql(commands: str, args=(), env=None) -> str:
    """Runs the commands, separated by semicolons, and returns stdout and stderr together."""
    out = utils.run_aql(SERVER + list(args) + ["-c", commands], timeout=60, env=env)
    return out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")


def rows(commands: str, args=()) -> list:
    """The rows of the last JSON document the commands printed."""
    return utils.json_documents(aql(commands, ["-o", "json"] + list(args)))[-1][0]


def stored(set_: str, key) -> dict | None:
    try:
        return utils.as_client.get((NS, set_, key))[2]
    except aerospike.exception.RecordNotFound:
        return None


def tombstones() -> int:
    """The namespace's tombstones, which only a durable delete leaves in an AP namespace."""
    for error, response in utils.as_client.info_all("namespace/" + NS).values():
        if error is None:
            stats = dict(pair.split("=", 1) for pair in response.strip().split(";") if "=" in pair)
            return int(stats["tombstones"])
    raise RuntimeError("no node answered namespace/" + NS)


def records(set_: str) -> dict:
    """Each record of the set, by its stored key; a record stored without its key is under None."""
    return {key[2]: bins for key, _, bins in utils.as_client.query(NS, set_).results()}


def at_terminal(test: unittest.TestCase, lines: list[bytes]) -> tuple[int, str, str]:
    """Runs aql at a pseudo-terminal, types each line at its prompt and then exit, and returns its exit code,
    everything it printed and the HOME it ran with."""
    home = tempfile.mkdtemp()
    test.addCleanup(shutil.rmtree, home)

    master, slave = pty.openpty()
    proc = subprocess.Popen(
        [utils.aql_path()] + SERVER,
        stdin=slave, stdout=slave, stderr=slave, start_new_session=True,
        env=dict(os.environ, HOME=home, TERM="dumb"),
    )
    os.close(slave)
    test.addCleanup(os.close, master)

    output = b""

    def read_until(text: bytes, count: int):
        """Reads until the text has appeared count times, or to the end of the output."""
        nonlocal output
        deadline = time.time() + 30

        while output.count(text) < count and time.time() < deadline:
            ready, _, _ = select.select([master], [], [], 0.2)

            if ready:
                try:
                    chunk = os.read(master, 65536)
                except OSError:
                    return

                if not chunk:
                    return

                output += chunk

    for i, line in enumerate(lines + [b"exit"]):
        read_until(b"aql> ", i + 1)
        os.write(master, line + b"\r")

    # aql may not exit while its output waits to be read.
    read_until(b"\0", 1)

    try:
        rc = proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        test.fail("aql didn't exit; it printed:\n" + output.decode(errors="replace"))

    return rc, output.decode(errors="replace"), home


def node_name() -> str:
    for error, response in utils.as_client.info_all("node").values():
        if error is None:
            return response.split("\t")[-1].strip()


class ExplainTest(unittest.TestCase):
    def test_explain_a_stored_record(self):
        utils.as_client.put((NS, "explain", "key1"), {"a": 1})
        row = rows("explain select * from test.explain where pk = 'key1'")[0]

        digest = bytes(aerospike.calc_digest(NS, "explain", "key1"))
        self.assertEqual(row["DIGEST"], digest.hex().upper())
        self.assertEqual(row["PARTITION"], (digest[0] | digest[1] << 8) & 4095)
        self.assertEqual(row["KEY_TYPE"], "STRING")
        self.assertEqual(row["NAMESPACE"], NS)
        self.assertEqual(row["SET"], "explain")
        self.assertEqual(row["MASTER NODE"], node_name())
        self.assertEqual(row["POLICY_KEY"], "AS_POLICY_KEY_SEND")
        self.assertEqual(row["TIMEOUT"], 1000)
        self.assertEqual(row["UDF"], "FALSE")
        self.assertEqual(row["STATUS"], "")

    def test_explain_a_missing_record_with_an_integer_key(self):
        row = rows("explain select * from test.explain where pk = 7")[0]

        self.assertEqual(row["DIGEST"], bytes(aerospike.calc_digest(NS, "explain", 7)).hex().upper())
        self.assertEqual(row["KEY_TYPE"], "INTEGER")
        self.assertIn("AEROSPIKE_ERR_RECORD_NOT_FOUND", row["STATUS"])

    def test_explain_follows_the_timeout_setting(self):
        row = rows("set timeout 2500; explain select * from test.explain where pk = 'key1'")[0]
        self.assertEqual(row["TIMEOUT"], 2500)

    def test_explain_as_a_table(self):
        out = aql("explain select * from test.explain where pk = 'key1'")

        self.assertIn("| DIGEST ", out)
        self.assertIn("1 row in set", out)


class ShowTest(unittest.TestCase):
    def test_show_bins_is_refused_by_database_7_and_later(self):
        """Every supported server is 7.0 or later, which removed the bins info command."""
        self.assertIn("Bins command not supported on server version >= 7.0.0.0", aql("show bins"))

    @parameterized.expand([("modules", "show modules"), ("indexes", "show indexes")])
    def test_an_empty_list_in_json(self, _, command):
        """BlobTest, which registers a module, and IndexQueryTest, which creates indexes, run after this, as pytest
        runs classes in file order. With nothing to list, the node is the list's only entry, with no comma before it
        (TOOLS-4761)."""
        entries, status = utils.json_documents(aql(command, ["-o", "json"]))[-1]

        self.assertEqual([list(entry) for entry in entries], [["node"]])
        self.assertEqual(status, [{"Status": 0}])


class TypedValueTest(unittest.TestCase):
    @parameterized.expand(
        [
            ("int", "INT('42')", 42),
            ("int64_max", "INT('9223372036854775807')", 2**63 - 1),
            ("int64_min", "INT('-9223372036854775808')", -(2**63)),
            ("decimal", "DECIMAL('42')", 42),
            ("numeric", "NUMERIC(42)", 42),
            ("cast_as_int", "CAST('123' AS INT)", 123),
            ("float", "FLOAT('1.5')", 1.5),
            # Too small for a normal double, which strtod() reports as ERANGE too, but a value all the same.
            ("float_subnormal", "FLOAT('1e-310')", 1e-310),
            ("real", "REAL(2.5)", 2.5),
            ("bool", "BOOL(1)", True),
            ("cast_as_bool", "CAST(0 AS BOOL)", False),
            ("bool_true", "BOOL(true)", True),
            ("bool_quoted_true", "BOOL('true')", True),
            ("cast_quoted_false_as_bool", "CAST('false' AS BOOL)", False),
            ("string", "STRING(77)", "77"),
            ("char", "CHAR(7)", "7"),
            ("text", "TEXT('t')", "t"),
            ("varchar", "VARCHAR(8)", "8"),
            ("cast_as_string", "CAST(7 AS STRING)", "7"),
            ("empty_string", "STRING('')", ""),
            ("json", 'JSON(\'{"a": 1.2, "b": [1, 2, 3], "c": true}\')', {"a": 1.2, "b": [1, 2, 3], "c": True}),
            ("list", 'LIST(\'[1, "two", 3]\')', [1, "two", 3]),
            ("map", 'MAP(\'{"a": 1, "b": 2}\')', {"a": 1, "b": 2}),
            ("lower_case_type_name", "list('[1]')", [1]),
        ]
    )
    def test_insert_a_typed_value(self, name, value, expected):
        out = aql("insert into test.typed (PK, v) values ('{}', {})".format(name, value))

        self.assertIn("OK, 1 record affected.", out)
        # assertEqual alone takes 1 for True and 1.0 for 1, so the stored type is checked too.
        record = stored("typed", name)
        self.assertEqual(record, {"v": expected})
        self.assertIs(type(record["v"]), type(expected))

    def test_insert_geojson(self):
        point = '{"type": "Point", "coordinates": [123.4, -56.7]}'
        self.assertIn("OK, 1 record affected.", aql("insert into test.typed (PK, v) values ('geo', GEOJSON('{}'))".format(point)))

        self.assertIsInstance(stored("typed", "geo")["v"], aerospike.GeoJSON)
        self.assertEqual(json.loads(str(stored("typed", "geo")["v"])), json.loads(point))

    @parameterized.expand(
        [
            ("list_from_an_object", 'LIST(\'{"a": 1}\')', "Invalid LIST value"),
            ("map_from_an_array", "MAP('[1, 2]')", "Invalid MAP value"),
            ("json", "JSON('{bad')", "Invalid JSON value"),
            ("int", "INT('42abc')", "Cannot cast"),
            ("float", "FLOAT('1.5x')", "Cannot cast"),
            ("bool", "BOOL('maybe')", "Cannot cast"),
            ("empty_int", "INT('')", "Cannot cast"),
            ("cast_empty_as_int", "CAST('' AS INT)", "Cannot cast"),
            # TOOLS-4762: a number beyond an int64 is refused, not clamped to INT64_MAX or INT64_MIN.
            ("int_beyond_int64", "INT('99999999999999999999')", "Cannot cast"),
            ("cast_below_int64_as_int", "CAST('-9223372036854775809' AS INT)", "Cannot cast"),
            ("empty_float", 'FLOAT("")', "Cannot cast"),
            # TOOLS-4794: a number beyond a double is refused, not stored as an infinity.
            ("float_beyond_double", "FLOAT('1e999')", "Cannot cast"),
            ("cast_beyond_double_as_float", "CAST('-1e999' AS FLOAT)", "Cannot cast"),
            ("empty_bool", "BOOL('')", "Cannot cast"),
            ("unknown_type", "CAST('1' AS NOSUCH)", "Unsupported command format"),
            ("geojson", "GEOJSON('not json')", "Error: (160)"),
        ]
    )
    def test_an_invalid_value_is_refused(self, name, value, error):
        out = aql("insert into test.typed (PK, v) values ('bad-{}', {})".format(name, value))

        self.assertIn(error, out)
        self.assertIsNone(stored("typed", "bad-" + name))

    @parameterized.expand(
        [
            ("beyond_int64", "99999999999999999999"),
            ("below_int64", "-99999999999999999999"),
            ("hex_beyond_int64", "0xffffffffffffffff"),
        ]
    )
    def test_an_unquoted_integer_outside_an_int64_is_refused(self, name, value):
        """Refused rather than clamped by strtoll() to INT64_MAX or INT64_MIN (TOOLS-4762)."""
        command = "insert into test.typed (PK, v) values ('unquoted-{}', {})".format(name, value)
        out = utils.run_aql(SERVER + ["-c", command], timeout=60)

        self.assertIn('Integer "{}" is outside the int64 range!'.format(value), out.stderr.decode())
        self.assertIsNone(stored("typed", "unquoted-" + name))

    @parameterized.expand([("beyond_double", "1" + "0" * 309 + ".0"), ("below_double", "-1" + "0" * 309 + ".0")])
    def test_an_unquoted_float_outside_a_double_is_refused(self, name, value):
        """Refused rather than stored by strtod() as an infinity (TOOLS-4794)."""
        command = "insert into test.typed (PK, v) values ('unquoted-{}', {})".format(name, value)
        out = utils.run_aql(SERVER + ["-c", command], timeout=60)

        self.assertIn('Float "{}" is outside the double range!'.format(value), out.stderr.decode())
        self.assertIsNone(stored("typed", "unquoted-" + name))

    def test_an_unquoted_int64_is_stored(self):
        aql("insert into test.typed (PK, v) values ('unquoted-max', 9223372036854775807); "
            "insert into test.typed (PK, v) values ('unquoted-min', -9223372036854775808)")

        self.assertEqual(stored("typed", "unquoted-max"), {"v": 2**63 - 1})
        self.assertEqual(stored("typed", "unquoted-min"), {"v": -(2**63)})

    def test_a_key_outside_an_int64_finds_no_record(self):
        """The key is refused, not clamped to INT64_MAX, so it can't find that record (TOOLS-4762)."""
        utils.as_client.put((NS, "typed", 2**63 - 1), {"v": "int64-max"})
        out = aql("select * from test.typed where pk = 99999999999999999999")

        self.assertIn('Integer "99999999999999999999" is outside the int64 range!', out)
        self.assertNotIn("int64-max", out)

    def test_a_refused_cast_is_one_error_on_stderr(self):
        out = utils.run_aql(SERVER + ["-c", "insert into test.typed (PK, v) values ('bad-cast', INT('abc'))"], timeout=60)
        stdout, stderr = out.stdout.decode(), out.stderr.decode()

        self.assertIn('Cannot cast "abc" to int!', stderr)
        self.assertNotIn("Cannot cast", stdout)
        self.assertEqual(stderr.count("Unsupported command format"), 1, stderr)
        self.assertIsNone(stored("typed", "bad-cast"))

    def test_select_shows_the_types(self):
        aql("insert into test.shown (PK, l, m) values ('k', LIST('[1, \"two\"]'), MAP('{\"a\": 1}'))")
        out = aql("select * from test.shown where pk = 'k'")

        self.assertIn("LIST('[1, \"two\"]')", out)
        self.assertIn("MAP('{\"a\":1}')", out)

    def test_select_without_types(self):
        aql("insert into test.shown (PK, l, m) values ('k', LIST('[1, \"two\"]'), MAP('{\"a\": 1}'))")
        out = aql("set output_types false; select * from test.shown where pk = 'k'")

        self.assertIn('[1, "two"]', out)
        self.assertIn('{"a":1}', out)
        self.assertNotIn("LIST(", out)
        self.assertNotIn("MAP(", out)

    def test_cast_primary_key(self):
        aql("insert into test.typed (PK, v) values (CAST('55' AS INT), 1)")
        self.assertEqual(stored("typed", 55), {"v": 1})


class IndexQueryTest(unittest.TestCase):
    """Geospatial queries, and queries of list and map indexes."""

    @classmethod
    def setUpClass(cls):
        aql(
            "insert into test.geo (PK, loc, tags, m, scores) values ('p1', "
            "GEOJSON('{\"type\": \"Point\", \"coordinates\": [1.0, 1.0]}'), LIST('[\"a\", \"b\"]'), "
            "MAP('{\"k1\": \"v1\"}'), LIST('[5, 50]')); "
            "insert into test.geo (PK, loc, tags, m, scores) values ('p2', "
            "GEOJSON('{\"type\": \"Point\", \"coordinates\": [50.0, 50.0]}'), LIST('[\"c\"]'), "
            "MAP('{\"k2\": \"v2\"}'), LIST('[500]')); "
            "insert into test.geo (PK, area) values ('r1', GEOJSON('" + POLYGON + "'))"
        )
        utils.create_index("geo-loc", "geo", "loc", "geo2dsphere")
        utils.create_index("geo-area", "geo", "area", "geo2dsphere")
        utils.create_index("geo-tags", "geo", "tags", "string", "list")
        utils.create_index("geo-scores", "geo", "scores", "numeric", "list")
        utils.create_index("geo-m-keys", "geo", "m", "string", "mapkeys")
        utils.create_index("geo-m-values", "geo", "m", "string", "mapvalues")

    def keys(self, where: str) -> list:
        return sorted(row["PK"] for row in rows("select * from test.geo " + where))

    def test_points_within_a_polygon(self):
        self.assertEqual(self.keys("where loc within GEOJSON('{}')".format(POLYGON)), ["p1"])

    def test_regions_that_contain_a_point(self):
        point = '{"type": "Point", "coordinates": [5.0, 5.0]}'
        self.assertEqual(self.keys("where area contains CAST('{}' AS GEOJSON)".format(point)), ["r1"])

    def test_no_region_contains_a_point_outside(self):
        point = '{"type": "Point", "coordinates": [20.0, 20.0]}'
        self.assertEqual(self.keys("where area contains CAST('{}' AS GEOJSON)".format(point)), [])

    def test_json_geojson(self):
        """JSON shows a GeoJSON bin as {"$geojson": <object>}; it was the GeoJSON's text, in quotes, as a string
        (TOOLS-4771)."""
        row = rows("select * from test.geo where pk = 'p1'")[0]

        self.assertEqual(row["loc"], {"$geojson": {"type": "Point", "coordinates": [1.0, 1.0]}})

    def test_json_geojson_in_a_list_and_a_map(self):
        point = {"type": "Point", "coordinates": [2.0, 3.0]}
        utils.as_client.put((NS, "geojson", "nested"),
                            {"gl": [aerospike.GeoJSON(point)], "gm": {"at": aerospike.GeoJSON(point)}})
        row = rows("select * from test.geojson where pk = 'nested'")[0]

        self.assertEqual(row["gl"], [{"$geojson": point}])
        self.assertEqual(row["gm"], {"at": {"$geojson": point}})

    def test_table_geojson(self):
        out = aql("select loc from test.geo where pk = 'p1'")

        self.assertIn("""GeoJSON('{"type": "Point", "coordinates": [1.0, 1.0]}')""", out)

    def test_within_needs_geojson(self):
        self.assertIn("Syntax error", aql("select * from test.geo where loc within 'notgeo'"))

    @parameterized.expand(
        [
            ("list", "in list where tags = 'b'", ["p1"]),
            ("list_range", "in list where scores between 1 and 100", ["p1"]),
            ("map_keys", "in mapkeys where m = 'k2'", ["p2"]),
            ("map_values", "in mapvalues where m = 'v1'", ["p1"]),
        ]
    )
    def test_collection_index(self, _, where, expected):
        self.assertEqual(self.keys(where), expected)

    def test_unknown_index_type(self):
        self.assertIn("Unsupported command format", aql("select * from test.geo in nosuchtype where m = 'v1'"))


class SettingTest(unittest.TestCase):
    @parameterized.expand(
        [
            ("verbose", "false"),
            ("output", "TABLE"),
            ("output_types", "true"),
            ("timeout", "1000"),
            ("socket_timeout", "-1"),
            ("lua_userpath", "/opt/aerospike/usr/udf/lua"),
            ("record_ttl", "0"),
            ("record_print_metadata", "false"),
            ("key_send", "true"),
            ("durable_delete", "false"),
            ("scan_records_per_second", "0"),
            ("no_bins", "false"),
            # Output that isn't to a terminal shows every byte of a blob.
            ("blob_limit", "0"),
        ]
    )
    def test_set_get_and_reset(self, name, default):
        value = {"false": "true", "true": "false", "TABLE": "RAW", "-1": "3000",
                 "/opt/aerospike/usr/udf/lua": "udfs"}.get(default, "2500")
        out = aql("get {0}; set {0} {1}; get {0}; reset {0}; get {0}".format(name, value))

        self.assertEqual(out.count("{} = {}\n".format(name.upper(), default)), 3, out)
        self.assertEqual(out.count("{} = {}\n".format(name.upper(), value)), 2, out)

    @parameterized.expand(
        [
            ("unquoted", "/tmp/aql-udf/lua", "/tmp/aql-udf/lua"),
            ("single_quoted", "'/tmp/aql udf'", "/tmp/aql udf"),
            ("double_quoted", '"/tmp/aql-udf"', "/tmp/aql-udf"),
            ("characters_the_lexer_refuses", "/tmp/c++/~udf", "/tmp/c++/~udf"),
        ]
    )
    def test_set_lua_userpath(self, _, value, path):
        """The path is read whole, though the lexer splits it at each slash, and without its quotes (TOOLS-4761)."""
        out = aql("set lua_userpath {}; get lua_userpath".format(value))
        self.assertEqual(out.count("LUA_USERPATH = {}\n".format(path)), 2, out)

    @parameterized.expand(
        [
            ("timeout", "abc"),
            ("timeout", "25x"),
            ("timeout", "2147483648"),
            ("socket_timeout", "abc"),
            ("socket_timeout", "-2147483649"),
            ("record_ttl", "abc"),
            ("record_ttl", "1.5"),
            ("scan_records_per_second", "abc"),
            ("scan_records_per_second", "100 200"),
            # The C client keeps these in a uint32, so a negative value would be a 49-day timeout, a TTL of over 136
            # years or no rate limit (TOOLS-4794).
            ("timeout", "-1"),
            ("scan_records_per_second", "-1"),
            ("record_ttl", "-4"),
            ("record_ttl", "-100"),
        ]
    )
    def test_set_refuses_a_value_that_is_not_an_int(self, name, value):
        """The setting keeps its value (TOOLS-4761), and the refusal says what it takes (TOOLS-4794)."""
        out = aql("set {0} 2500; set {0} {1}; get {0}".format(name, value))

        self.assertIn('{}: invalid value "{}", expected an integer from '.format(name.upper(), value), out)
        self.assertIn("Unsupported command format", out)
        self.assertEqual(out.count("{} = 2500\n".format(name.upper())), 2, out)

    def test_set_refusal_names_the_range(self):
        out = aql("set timeout 100 200")
        self.assertIn('TIMEOUT: invalid value "100 200", expected an integer from 0 to 2147483647\n', out)

    @parameterized.expand([("socket_timeout", "-1"), ("record_ttl", "-2"), ("record_ttl", "-3")])
    def test_set_takes_a_special_negative_value(self, name, value):
        """-1 is SOCKET_TIMEOUT's client default; -2 keeps a record's TTL and -3 takes the client's default TTL."""
        out = aql("set {0} {1}; get {0}".format(name, value))
        self.assertEqual(out.count("{} = {}\n".format(name.upper(), value)), 2, out)

    def test_record_ttl_minus_2_keeps_the_ttl(self):
        aql("set record_ttl 1000; insert into test.settings (PK, a) values ('keep-ttl', 1); "
            "set record_ttl -2; insert into test.settings (PK, a) values ('keep-ttl', 2)")
        record = utils.as_client.get((NS, "settings", "keep-ttl"))

        self.assertEqual(record[2], {"a": 2})
        self.assertGreater(record[1]["ttl"], 900)
        self.assertLessEqual(record[1]["ttl"], 1000)

    @parameterized.expand([("single", "'/x"), ("mixed", "\"/x'"), ("lone", "'")])
    def test_set_refuses_an_unclosed_quote(self, _, value):
        """The value was stored with its quote, so LUA_USERPATH became '/x (TOOLS-4794). A file, one command a line:
        -c's ';' splitter doesn't split inside an open quote."""
        with tempfile.NamedTemporaryFile("w", suffix=".aql", delete=False) as f:
            f.write("set lua_userpath /tmp/known\nset lua_userpath {}\nget lua_userpath\n".format(value))

        self.addCleanup(os.remove, f.name)
        out = utils.run_aql(SERVER + ["-f", f.name], timeout=60)
        text = out.stdout.decode() + out.stderr.decode()

        self.assertIn("Syntax error near token", text)
        self.assertNotIn("LUA_USERPATH = {}".format(value), text)
        self.assertIn("LUA_USERPATH = /tmp/known\n", text.split("get lua_userpath")[-1])

    def test_set_lua_userpath_refuses_a_path_too_long_for_the_client(self):
        """The C client's Lua config holds 255 bytes, so a longer path is refused rather than cut short (TOOLS-4762).
        The setting keeps its value."""
        longest = "/" + "d" * 254
        out = aql("set lua_userpath {0}; set lua_userpath {0}x; get lua_userpath".format(longest))

        self.assertIn("LUA_USERPATH: path is longer than 255 bytes\n", out)
        self.assertEqual(out.count("LUA_USERPATH = {}\n".format(longest)), 2, out)

    def test_reset_output_reaches_the_renderer(self):
        """RESET OUTPUT switches the renderer back to TABLE, not only the setting (TOOLS-4762)."""
        utils.as_client.put((NS, "settings", "reset-output"), {"a": 1})
        out = aql("set output json; reset output; select * from test.settings where pk = 'reset-output'")

        self.assertIn("1 row in set", out)
        self.assertNotIn('"Status"', out)
        # Raw and mute output print no "Status" either: only a table has borders.
        self.assertIn("+--", out)

    def test_set_takes_a_negative_int(self):
        out = aql("set record_ttl -1; get record_ttl")
        self.assertEqual(out.count("RECORD_TTL = -1\n"), 2, out)

    @parameterized.expand([("get", "get nosuch"), ("set", "set nosuch 1"), ("reset", "reset nosuch")])
    def test_unknown_setting(self, _, command):
        self.assertIn("Unsupported command format", aql(command))

    def test_record_ttl(self):
        aql("set record_ttl 1000; insert into test.settings (PK, a) values ('ttl', 1)")
        ttl = utils.as_client.get((NS, "settings", "ttl"))[1]["ttl"]

        self.assertGreater(ttl, 900)
        self.assertLessEqual(ttl, 1000)

    def test_key_send(self):
        aql("insert into test.sent (PK, a) values ('with-key', 1); set key_send false; "
            "insert into test.sent (PK, a) values ('without-key', 2)")

        self.assertEqual(records("sent"), {"with-key": {"a": 1}, None: {"a": 2}})

    def test_durable_delete_reaches_the_server(self):
        """A durable delete leaves a tombstone and a plain one doesn't, which shows aql asked for one."""
        utils.as_client.put((NS, "settings", "plain"), {"a": 1})
        utils.as_client.put((NS, "settings", "durable"), {"a": 1})
        before = tombstones()

        out = aql("delete from test.settings where pk = 'plain'")
        self.assertIn("OK, 1 record affected.", out)
        self.assertEqual(tombstones(), before)

        out = aql("set durable_delete true; delete from test.settings where pk = 'durable'")
        self.assertIn("OK, 1 record affected.", out)
        self.assertIsNone(stored("settings", "durable"))
        self.assertEqual(tombstones(), before + 1)

    def test_record_print_metadata(self):
        utils.as_client.put((NS, "settings", "meta"), {"a": 1})
        out = aql("set record_print_metadata true; select * from test.settings where pk = 'meta'")

        self.assertIn("{ttl}", out)
        self.assertIn("{gen}", out)

    def test_no_bins(self):
        utils.as_client.put((NS, "nobins", "k"), {"secret_bin": 1})
        out = aql("set no_bins true; select * from test.nobins")

        self.assertIn("{digest}", out)
        self.assertNotIn("secret_bin", out)
        self.assertIn("1 row in set", out)

    def test_echo(self):
        out = aql("set echo false; show namespaces; set echo true; show sets")

        self.assertNotIn("show namespaces", out)
        self.assertIn("show sets", out)

    def test_verbose_option_logs_the_client(self):
        self.assertIn("Add node", aql("show namespaces", ["-v"]))


class CommandFileTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.dir)

    def command_file(self, key: str, name: str = None) -> str:
        path = os.path.join(self.dir, (name or key) + ".aql")

        with open(path, "w") as f:
            f.write("insert into test.files (PK, a) values ('{0}', 1)\n-- a comment\n\n"
                    "select a from test.files where pk = '{0}'\n".format(key))

        return path

    def assert_ran(self, out: str, key: str):
        self.assertIn("OK, 1 record affected.", out)
        self.assertIn('"{}"'.format(key), out)
        self.assertIn("1 row in set", out)
        self.assertEqual(stored("files", key), {"a": 1})

    def test_file_option(self):
        out = utils.run_aql(SERVER + ["-f", self.command_file("option")], timeout=60)

        self.assertEqual(out.returncode, 0)
        self.assert_ran(out.stdout.decode(), "option")

    def test_run_command(self):
        self.assert_ran(aql("run '{}'".format(self.command_file("run"))), "run")

    def test_run_a_missing_file(self):
        missing = os.path.join(self.dir, "missing.aql")
        self.assertIn("Error: cannot open file {} : No such file or directory".format(missing),
                      aql("run '{}'".format(missing)))

    def test_file_option_with_a_missing_file(self):
        missing = os.path.join(self.dir, "missing.aql")
        out = utils.run_aql(SERVER + ["-f", missing], timeout=60)

        self.assertEqual(out.returncode, 255, out.stderr.decode())
        self.assertIn("Error: cannot open file {} : No such file or directory".format(missing), out.stderr.decode())

    def test_file_option_with_a_directory(self):
        """A read error isn't the end of the file: it exited 0 (TOOLS-4794)."""
        out = utils.run_aql(SERVER + ["-f", self.dir], timeout=60)

        self.assertEqual(out.returncode, 255, out.stderr.decode())
        self.assertIn("Error: cannot read file {} : Is a directory".format(self.dir), out.stderr.decode())

    def run_file(self, content: bytes, name: str) -> str:
        path = os.path.join(self.dir, name)

        with open(path, "wb") as f:
            f.write(content)

        out = utils.run_aql(SERVER + ["-f", path], timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr.decode())
        return out.stdout.decode() + out.stderr.decode()

    def test_last_line_without_a_newline(self):
        """The last byte of every line was cut as its newline, so 2500 became 250 (TOOLS-4794)."""
        self.assertIn("TIMEOUT = 2500\n", self.run_file(b"set timeout 2500\nget timeout", "last-line.aql"))

    def test_crlf_lines(self):
        """A CRLF line kept its '\\r', so the value was refused."""
        self.assertIn("TIMEOUT = 100\n", self.run_file(b"set timeout 100\r\nget timeout\r\n", "crlf.aql"))

    def test_carriage_return_inside_a_line_is_kept(self):
        self.run_file(b"insert into test.files (PK, a) values ('cr', 'a\rb')\n", "cr.aql")
        self.assertEqual(stored("files", "cr"), {"a": "a\rb"})

    def test_file_option_with_a_quote_in_the_name(self):
        """-f opens the file itself rather than through a RUN command, whose quotes can't hold a quote in the name."""
        path = self.command_file("quoted", "it's")
        out = utils.run_aql(SERVER + ["-f", path], timeout=60)

        self.assertEqual(out.returncode, 0)
        self.assert_ran(out.stdout.decode(), "quoted")


class TableCellTest(unittest.TestCase):
    """Table cells hold their whole value; they were cut at 254 characters, with no mark (TOOLS-4772)."""

    LONG = "x" * 300
    BYTES = bytes(range(256)) * 3 + bytes(11)

    @classmethod
    def setUpClass(cls):
        utils.as_client.put((NS, "cells", "k"), {"s": cls.LONG, "b": bytearray(cls.BYTES)},
                            policy={"key": aerospike.POLICY_KEY_SEND})

    def test_long_string(self):
        out = aql("select s from test.cells where pk = 'k'")

        self.assertIn('| "{}" |'.format(self.LONG), out)

    def test_blob_at_blob_limit_0(self):
        """BLOB_LIMIT 0 shows every byte, in a table cell too."""
        out = aql("select b from test.cells where pk = 'k'", ["--blob-limit", "0"])

        self.assertIn("| BLOB({}) |".format(self.BYTES.hex().upper()), out)

    def test_more_bins_than_columns(self):
        """A table has 64 columns: a query naming more shows the first 64. The names past 64 were written past the
        end of the table's columns."""
        bins = ",".join("b{}".format(i) for i in range(1, 66)) + ",s"
        out = utils.run_aql(SERVER + ["-c", "select {} from test.cells".format(bins)], timeout=60)
        text = out.stdout.decode()

        self.assertEqual(out.returncode, 0, text)
        header = next(line for line in text.splitlines() if line.startswith("| b1 "))
        self.assertEqual(header.count("|"), 65)
        self.assertIn("1 row in set", text)


class WideCellTest(unittest.TestCase):
    """A column is padded to at most 254 characters, as wide as a cell was cut to before 9.4.0. A longer cell prints
    whole and overflows its row, rather than pad every row and border to its width (TOOLS-4794)."""

    @classmethod
    def setUpClass(cls):
        # Its own set: a second record in test.cells would change TableCellTest's row counts.
        utils.as_client.put((NS, "widecells", "long"), {"s": "x" * 1000})
        utils.as_client.put((NS, "widecells", "short"), {"s": "y"})

    def test_short_rows_keep_their_width(self):
        out = aql("select s from test.widecells")
        lines = out.splitlines()

        self.assertIn('| "{}" |'.format("x" * 1000), out)
        self.assertIn('| ' + '"y"'.ljust(254) + ' |', lines)
        self.assertIn('+' + '-' * 256 + '+', lines)
        self.assertFalse(any(line.startswith("+") and len(line) > 258 for line in lines), out)


class OutputModeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        utils.as_client.put((NS, "output", "r1"), {"a": 1, "l": [1, 2]})

    @parameterized.expand([("short", "-n"), ("long", "--outputtypes")])
    def test_option_without_types(self, _, opt):
        """The option takes no argument, so the -c after it is still the command (TOOLS-4761). The long option
        ignores a value given with =."""
        out = utils.run_aql(SERVER + [opt, "-c", "select * from test.output where pk = 'r1'"], timeout=60,
                            stdin=subprocess.DEVNULL)
        text = out.stdout.decode()

        self.assertIn("[1, 2]", text)
        self.assertNotIn("LIST(", text)
        self.assertIn("1 row in set", text)

    @parameterized.expand([("false", "false"), ("true", "true"), ("bogus", "bogus")])
    def test_long_option_ignores_a_value(self, _, value):
        """9.3 required a value and turned types off for any; 9.4.0 refused one (TOOLS-4794)."""
        out = utils.run_aql(SERVER + ["--outputtypes=" + value, "-c", "select * from test.output where pk = 'r1'"],
                            timeout=60, stdin=subprocess.DEVNULL)

        self.assertEqual(out.returncode, 0, out.stderr.decode())
        self.assertIn("[1, 2]", out.stdout.decode())
        self.assertNotIn("LIST(", out.stdout.decode())
        self.assertEqual(out.stderr.decode().count("--outputtypes takes no value; types are off\n"), 1)

    @parameterized.expand([("bare_short", ["-n"]), ("bare_long", ["--outputtypes"])])
    def test_option_without_a_value_gives_no_note(self, _, opts):
        out = utils.run_aql(SERVER + opts + ["-c", "select * from test.output where pk = 'r1'"], timeout=60)
        self.assertNotIn("takes no value", out.stderr.decode())

    @parameterized.expand([("command", ["-nc"], "table"), ("output", ["-no", "json", "-c"], "json")])
    def test_short_option_in_a_cluster(self, _, opts, mode):
        out = utils.run_aql(SERVER + opts + ["select * from test.output where pk = 'r1'"], timeout=60)
        text = out.stdout.decode()

        self.assertEqual(out.returncode, 0, out.stderr.decode())
        self.assertIn('"Status"' if mode == "json" else "1 row in set", text)

    def test_mute_hides_rows(self):
        out = aql("select * from test.output where pk = 'r1'; insert into test.output (PK, a) values ('m1', 2)",
                  ["-o", "mute"])

        self.assertNotIn('"r1"', out)
        self.assertNotIn("+--", out)
        self.assertIn("1 row in set", out)
        self.assertIn("OK, 1 record affected.", out)
        self.assertEqual(stored("output", "m1"), {"a": 2})

    def test_set_output_mute_and_back(self):
        out = aql("set output mute; select * from test.output where pk = 'r1'; set output table; "
                  "select * from test.output where pk = 'r1'")

        self.assertEqual(out.count('"r1"'), 1)

    def test_raw_rows(self):
        out = aql("select * from test.output where pk = 'r1'", ["-o", "raw"])

        self.assertIn("*************************** 1. row ***************************", out)
        self.assertIn('PK: "r1"', out)
        self.assertIn("a: 1\n", out)
        self.assertIn("l: LIST('[1, 2]')\n", out)

    def test_show_as_raw(self):
        out = aql("show namespaces", ["-o", "raw"])

        self.assertIn('namespaces: "test"\n', out)
        self.assertIn("1 row in set", out)

    def test_show_muted(self):
        out = aql("show namespaces", ["-o", "mute"])

        self.assertNotIn('"test"', out)
        self.assertIn("1 row in set", out)

    def test_json_error(self):
        out = aql("select * from test.output where pk = 'missing'", ["-o", "json"])
        status = utils.json_documents(out)[-1][-1][0]

        self.assertEqual(status["Status"], 2)
        self.assertIn("AEROSPIKE_ERR_RECORD_NOT_FOUND", status["Message"])

    def test_json_query_error(self):
        out = aql("select * from test.output where a = 1", ["-o", "json"])
        status = utils.json_documents(out)[-1][-1][0]

        self.assertEqual(status["Status"], 201)
        self.assertIn("AEROSPIKE_ERR_INDEX_NOT_FOUND", status["Message"])

    @parameterized.expand([("raw", "raw"), ("mute", "mute")])
    def test_error(self, _, mode):
        out = aql("select * from test.output where pk = 'missing'", ["-o", mode])
        self.assertIn("Error: (2) ", out)

    def test_help_for_a_command(self):
        self.assertIn("SELECT <bins> FROM <ns>[.<set>]", aql("help select"))

    def test_help_for_an_unknown_command(self):
        self.assertIn("ERROR: 404: COMMAND NOT FOUND : nosuch", aql("help nosuch"))


# A blob's bytes, as the client writes them, and as table and raw output show them.
BLOB = bytes.fromhex("0001ABFF")
BIG = bytes(range(40))
BIG_HEX = BIG.hex().upper()

# The bytes types a Lua UDF gives a blob, and the language table and raw output name for each.
LANGUAGES = [(7, "java"), (8, "csharp"), (9, "python"), (10, "ruby"), (11, "php"), (12, "erlang")]


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


class BlobTest(unittest.TestCase):
    """Blobs in table, raw and JSON output (TOOLS-4763). Table and raw output show uppercase hex, as
    BLOB(0001ABFF), with the size first when BLOB_LIMIT cuts a blob short. JSON output shows every byte, as
    {"$blob": "<base64>"}."""

    @classmethod
    def setUpClass(cls):
        utils.as_client.put(
            (NS, "blobs", "r"),
            {
                "b": BLOB,
                "empty": bytearray(),
                "big": BIG,
                "l": [bytes.fromhex("CAFE"), 1, b""],
                "m": {bytes.fromhex("07"): "seven", "k": bytes.fromhex("BEEF")},
                # Key-ordered, so the empty blob is not the map's last entry.
                "me": aerospike.KeyOrderedDict({"a": b"", "b": 1}),
            },
        )
        utils.as_client.put((NS, "blobkey", bytearray(b"\x01\x02")), {"a": 1}, policy={"key": aerospike.POLICY_KEY_SEND})
        utils.as_client.operate((NS, "blobs", "hll"), [hll_operations.hll_add("visitors", ["a", "b", "c"], 10)])

        # A client writes a blob with a language's type only by serializing; a UDF can set the type.
        aql("register module '{}'".format(utils.absolute_path("lua", "blobs.lua")))
        utils.as_client.put((NS, "blobs", "typed"), {"n": 1})

        for type_, _ in LANGUAGES + [(4, None)]:
            aql("execute blobs.typed('t{}', 'ACED0005', {}) on test.blobs where pk = 'typed'".format(type_, type_))

    def raw(self, commands: str, args=()) -> str:
        return aql(commands, ["-o", "raw"] + list(args))

    def test_table(self):
        out = aql("select b, empty from test.blobs where pk = 'r'")

        self.assertIn("| BLOB(0001ABFF) |", out)
        self.assertIn("| BLOB()", out)

    def test_raw(self):
        out = self.raw("select b, empty from test.blobs where pk = 'r'")

        self.assertIn("b: BLOB(0001ABFF)\n", out)
        # An empty blob was printf's "(null)".
        self.assertIn("empty: BLOB()\n", out)

    def test_without_types(self):
        out = self.raw("set output_types false; select b, empty, l from test.blobs where pk = 'r'")

        self.assertIn("b: 0001ABFF\n", out)
        self.assertIn("empty: \n", out)
        self.assertIn("l: [CAFE, 1, ]\n", out)

    def test_in_a_list_and_a_map(self):
        """The C client printed nested blobs as unquoted spaced hex, and an empty one as <NULL> in a list. In a
        map, it stopped at an empty blob."""
        out = self.raw("select l, m, me from test.blobs where pk = 'r'")

        self.assertIn("l: LIST('[BLOB(CAFE), 1, BLOB()]')\n", out)
        self.assertIn('"k":BLOB(BEEF)', out)
        self.assertIn('BLOB(07):"seven"', out)
        self.assertIn('"a":BLOB(), "b":1', out)

    def test_cut_short(self):
        out = self.raw("set blob_limit 4; select b, big, l from test.blobs where pk = 'r'")

        self.assertIn("big: BLOB(40 B: 00010203...)\n", out)
        # A blob no longer than the limit shows whole.
        self.assertIn("b: BLOB(0001ABFF)\n", out)

    def test_cut_short_in_a_list(self):
        out = self.raw("set blob_limit 1; select l from test.blobs where pk = 'r'")
        self.assertIn("l: LIST('[BLOB(2 B: CA...), 1, BLOB()]')\n", out)

    def test_cut_short_without_types(self):
        out = self.raw("set blob_limit 4; set output_types false; select big from test.blobs where pk = 'r'")
        self.assertIn("big: 40 B: 00010203...\n", out)

    def test_whole_by_default_when_output_is_not_a_terminal(self):
        out = self.raw("get blob_limit; select big from test.blobs where pk = 'r'")

        self.assertIn("BLOB_LIMIT = 0\n", out)
        self.assertIn("big: BLOB({})\n".format(BIG_HEX), out)

    def test_cut_short_by_default_at_a_terminal(self):
        rc, text, _ = at_terminal(self, [b"get blob_limit", b"set output raw", b"select big from test.blobs where pk = 'r'"])

        self.assertEqual(rc, 0, text)
        self.assertIn("BLOB_LIMIT = 32", text)
        self.assertIn("big: BLOB(40 B: {}...)".format(BIG_HEX[:64]), text)

    def test_blob_limit_option(self):
        out = self.raw("get blob_limit; select big from test.blobs where pk = 'r'", ["--blob-limit", "4"])

        self.assertIn("BLOB_LIMIT = 4\n", out)
        self.assertIn("big: BLOB(40 B: 00010203...)\n", out)

    @parameterized.expand([("negative", "-1"), ("not_a_number", "4x"), ("empty", "")])
    def test_blob_limit_option_refuses(self, _, value):
        out = utils.run_aql(SERVER + ["--blob-limit=" + value, "-c", "get blob_limit"], timeout=60)

        self.assertEqual(out.returncode, 255, out.stderr.decode())
        self.assertIn('--blob-limit: invalid value "{}", expected an integer from 0 to 2147483647'.format(value),
                      out.stderr.decode())

    def test_blob_limit_setting_refuses_a_negative_value(self):
        out = aql("set blob_limit 4; set blob_limit -1; get blob_limit")

        self.assertIn("Unsupported command format", out)
        self.assertEqual(out.count("BLOB_LIMIT = 4\n"), 2, out)

    def test_hll(self):
        """A HyperLogLog's bytes mean nothing in hex, so table and raw output show its size."""
        size = len(utils.as_client.get((NS, "blobs", "hll"))[2]["visitors"])

        self.assertIn("visitors: HLL({} B)\n".format(size), self.raw("select * from test.blobs where pk = 'hll'"))

    @parameterized.expand(LANGUAGES)
    def test_language(self, type_, language):
        out = self.raw("set blob_limit 2; select * from test.blobs where pk = 'typed'")

        self.assertIn("t{}: BLOB({}, 4 B: ACED...)\n".format(type_, language), out)
        self.assertIn("t4: BLOB(4 B: ACED...)\n", out)

    def test_primary_key(self):
        self.assertIn("BLOB(0102)", aql("select * from test.blobkey"))

    def json_record(self, pk: str, args=()) -> dict:
        return rows("select * from test.blobs where pk = '{}'".format(pk), args)[0]

    def test_json(self):
        """A blob was the string "00 01 AB FF", which a string with that text printed as too."""
        row = self.json_record("r")

        self.assertEqual(row["b"], {"$blob": b64(BLOB)})
        # An empty blob was left out.
        self.assertEqual(row["empty"], {"$blob": ""})
        self.assertEqual(row["l"], [{"$blob": b64(bytes.fromhex("CAFE"))}, 1, {"$blob": ""}])
        self.assertEqual(row["m"], {"BLOB(07)": "seven", "k": {"$blob": b64(bytes.fromhex("BEEF"))}})
        self.assertEqual(row["me"], {"a": {"$blob": ""}, "b": 1})

    def test_json_shows_every_byte(self):
        self.assertEqual(self.json_record("r", ["--blob-limit", "4"])["big"], {"$blob": b64(BIG)})

    def test_json_hll(self):
        hll = bytes(utils.as_client.get((NS, "blobs", "hll"))[2]["visitors"])
        self.assertEqual(self.json_record("hll")["visitors"], {"$hll": b64(hll)})

    def test_json_language(self):
        row = self.json_record("typed")

        for type_, language in LANGUAGES:
            self.assertEqual(row["t{}".format(type_)], {"$blob": b64(bytes.fromhex("ACED0005")), "type": language})

        self.assertEqual(row["t4"], {"$blob": b64(bytes.fromhex("ACED0005"))})

    def test_json_primary_key(self):
        self.assertEqual(rows("select * from test.blobkey")[0]["PK"], {"$blob": b64(b"\x01\x02")})

    def test_vector_that_does_not_decode(self):
        """Bytes of the vector type that aren't a vector show by their size, and as a blob in JSON (TOOLS-4764).
        Database 8.2.0 and earlier store such bytes without checking them; a server that refuses them skips."""
        out = aql("execute blobs.typed('badvec', '0102', 16) on test.blobs where pk = 'typed'")

        if "badvec" not in stored("blobs", "typed"):
            # Only a server that checks vectors may refuse them: anywhere else, the UDF failed.
            self.assertGreater(utils.server_version(), (8, 2, 0), out)
            self.skipTest("the server refuses malformed vectors")

        self.assertIn("badvec: VECTOR(2 B)\n", self.raw("select badvec from test.blobs where pk = 'typed'"))
        self.assertEqual(self.json_record("typed")["badvec"], {"$blob": b64(b"\x01\x02"), "type": "vector"})


    def test_vector_with_a_nan_is_a_blob_in_json(self):
        """JSON can't hold a NaN, which was left out of the values, shifting the rest (TOOLS-4794). Such a vector is
        a blob of type "vector" in JSON."""
        data = struct.pack("<BBI", 1, 0x03, 4) + struct.pack("<4f", 1.0, float("nan"), 3.0, 4.0)
        out = aql("execute blobs.typed('nanvec', '{}', 16) on test.blobs where pk = 'typed'".format(data.hex().upper()))

        if "nanvec" not in stored("blobs", "typed"):
            self.assertGreater(utils.server_version(), (8, 2, 0), out)
            self.skipTest("the server refuses a vector with a NaN")

        self.assertEqual(self.json_record("typed")["nanvec"], {"$blob": b64(data), "type": "vector"})


class InteractiveTest(unittest.TestCase):
    """aql at a terminal, with its readline prompt and history."""

    def test_prompt(self):
        rc, text, home = at_terminal(self, [b"show namespaces", b"get output"])

        self.assertEqual(rc, 0, text)
        self.assertIn('"test"', text)
        self.assertIn("OUTPUT = TABLE", text)

        with open(os.path.join(home, ".aql_history")) as f:
            # macOS's libedit writes a space as \040; GNU readline writes it as is.
            history = f.read().replace("\\040", " ")

        self.assertIn("show namespaces", history)
        self.assertIn("get output", history)

    def run_at_prompt(self, cwd: str, env: dict) -> subprocess.CompletedProcess:
        """aql at its prompt, reading commands from a pipe, which reads and writes the history."""
        return utils.run_aql(SERVER, piped="show namespaces\n", cwd=cwd, env=env, timeout=60)

    def test_no_history_without_home(self):
        """Without HOME, the history path was "(null)/.aql_history", in the current directory (TOOLS-4752)."""
        cwd = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, cwd)
        os.mkdir(os.path.join(cwd, "(null)"))
        env = {k: v for k, v in os.environ.items() if k != "HOME"}

        out = self.run_at_prompt(cwd, env)

        self.assertEqual(out.returncode, 0, out.stderr.decode())
        self.assertEqual(os.listdir(cwd), ["(null)"])
        self.assertEqual(os.listdir(os.path.join(cwd, "(null)")), [])

    def test_history_under_a_long_home(self):
        """A long HOME was cut short, and the history written beside it (TOOLS-4752)."""
        parent = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, parent)
        home = os.path.join(parent, "h" * 150)
        os.mkdir(home)

        out = self.run_at_prompt(parent, dict(os.environ, HOME=home))

        self.assertEqual(out.returncode, 0, out.stderr.decode())
        self.assertEqual(os.listdir(home), [".aql_history"])
        self.assertEqual(os.listdir(parent), ["h" * 150])

        with open(os.path.join(home, ".aql_history")) as f:
            self.assertIn("show", f.read())

    def test_command_runs_leave_the_history_alone(self):
        """-c and -f runs read, truncated and rewrote the history, so runs that overlapped could shorten it
        (TOOLS-4794)."""
        home = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, home)
        history = os.path.join(home, ".aql_history")

        with open(history, "w") as f:
            f.write("".join("command {}\n".format(i) for i in range(10)))

        os.utime(history, (1_000_000_000, 1_000_000_000))
        before = os.stat(history)
        commands = os.path.join(home, "commands.aql")

        with open(commands, "w") as f:
            f.write("show namespaces\n")

        env = dict(os.environ, HOME=home)
        utils.run_aql(SERVER + ["-c", "show namespaces"], env=env, timeout=60)
        utils.run_aql(SERVER + ["-f", commands], env=env, timeout=60)

        after = os.stat(history)
        self.assertEqual((after.st_size, after.st_mtime), (before.st_size, before.st_mtime))


class ConfigFileOptionTest(unittest.TestCase):
    """The [cluster] and [aql] options of a config file, shown with GET against a server."""

    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.dir)

    def run_with(self, content: str, args=()) -> str:
        path = os.path.join(self.dir, "astools.conf")

        with open(path, "w") as f:
            f.write(content)

        out = utils.run_aql(
            ["--only-config-file", path] + list(args)
            + ["-c", "get timeout; get socket_timeout; get output; get output_types; get lua_userpath; get blob_limit"],
            timeout=60, env=dict(os.environ, HOME=self.dir),
        )
        return out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

    def test_cluster_and_aql_sections(self):
        out = self.run_with(
            '[cluster]\nhost = "{}"\nport = {}\n'
            '[aql]\ntimeout = 2500\nsocket-timeout = 3000\nthreadpoolsize = 4\noutputmode = "raw"\n'
            'outputtypes = false\nudfuser = "/tmp/udfs"\nblob-limit = 7\n'.format(utils.SERVER_IP, utils.PORT)
        )

        for line in ["TIMEOUT = 2500", "SOCKET_TIMEOUT = 3000", "OUTPUT = RAW", "OUTPUT_TYPES = false",
                     "LUA_USERPATH = /tmp/udfs", "BLOB_LIMIT = 7"]:
            self.assertIn(line + "\n", out)

    def test_instance_sections(self):
        """An instance reads [cluster_<instance>], and [aql_<instance>] in place of [aql]."""
        out = self.run_with(
            '[cluster]\nhost = "192.0.2.1"\n[cluster_x]\nhost = "{}"\nport = {}\n'
            '[aql]\ntimeout = 2500\nsocket-timeout = 3000\n[aql_x]\ntimeout = 777\noutputmode = "mute"\n'.format(
                utils.SERVER_IP, utils.PORT),
            ["--instance", "x"],
        )

        self.assertIn("TIMEOUT = 777\n", out)
        self.assertIn("OUTPUT = MUTE\n", out)
        # [aql] is replaced whole, so its socket-timeout is not read.
        self.assertIn("SOCKET_TIMEOUT = -1\n", out)

    def test_too_long_udfuser_in_an_include_directory_is_not_applied(self):
        """The path was stored before it was checked, so a skipped include-directory file left it in effect
        (TOOLS-4794)."""
        include = tempfile.mkdtemp(dir=self.dir)

        with open(os.path.join(include, "long.conf"), "w") as f:
            f.write('[aql]\nudfuser = "/{}"\n'.format("d" * 255))

        out = self.run_with('[cluster]\nhost = "{}"\nport = {}\n[aql]\nudfuser = "/tmp/udfs"\n[include]\ndirectory = "{}"\n'
                            .format(utils.SERVER_IP, utils.PORT, include))

        self.assertIn("Skipped config file {}".format(os.path.join(include, "long.conf")), out)
        self.assertIn("LUA_USERPATH = /tmp/udfs\n", out)

    def test_port_beyond_an_int_is_refused(self):
        """2^32 + 10000 once wrapped around to the server's port 10000 (TOOLS-4761). The error gives the range, as
        the command line does (TOOLS-4794)."""
        out = self.run_with('[cluster]\nhost = "{}"\nport = {}\n'.format(utils.SERVER_IP, 2**32 + utils.PORT))

        self.assertIn("Invalid parameter value for `port` in `cluster` section: expected an integer from 1 to 65535.",
                      out)
        self.assertNotIn("TIMEOUT = ", out)


class CommandLineOptionTest(unittest.TestCase):
    """The numbers given on the command line, shown with GET against a server."""

    def test_number_options(self):
        # -2, not -1, which is SOCKET_TIMEOUT's default and would pass if the option weren't applied.
        out = aql("get timeout; get socket_timeout", ["-T", "2500", "--socket-timeout", "-2", "-z", "4"])

        self.assertIn("TIMEOUT = 2500\n", out)
        self.assertIn("SOCKET_TIMEOUT = -2\n", out)

    def test_port_beyond_a_port_is_refused(self):
        """65536 + 10000 once wrapped around in the C client's 16-bit port, to the server's port 10000 (TOOLS-4762)."""
        port = str(2**16 + utils.PORT)
        out = utils.run_aql(["--no-config-file", "-h", utils.SERVER_IP, "-p", port, "-c", "show namespaces"], timeout=60)
        text = out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

        self.assertEqual(out.returncode, 255, text)
        self.assertIn('--port: invalid value "{}", expected an integer from 1 to 65535\n'.format(port), text)
        self.assertNotIn('"test"', text)
