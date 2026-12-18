"""UDF commands that no other suite ran (TOOLS-4760): SHOW MODULES and REMOVE MODULE, AGGREGATE (stream UDFs), and
EXECUTE as a background scan or query job. CI runs this suite against each supported server version."""

import os
import re
import shutil
import tempfile
import time
import unittest

from parameterized import parameterized

import utils

NS = "test"
SERVER = ["--no-config-file", "-h", utils.SERVER_IP, "-p", str(utils.PORT)]
LUA = utils.absolute_path("lua")


def setUpModule():
    utils.run_containers(utils.SET_NAME, 1, version=utils.AEROSPIKE_VERSION)
    utils.create_client()


def tearDownModule():
    utils.shutdown_containers(utils.SET_NAME)


def aql(commands: str, args=()) -> str:
    out = utils.run_aql(SERVER + list(args) + ["-c", commands], timeout=60)
    return out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")


def rows(commands: str, args=()) -> list:
    return utils.json_documents(aql(commands, ["-o", "json"] + list(args)))[-1][0]


def register(module: str) -> str:
    return aql("register module '{}/{}'".format(LUA, module))


class ModuleTest(unittest.TestCase):
    def modules(self) -> dict:
        """The modules SHOW MODULES lists; its last row names the node."""
        return {row["filename"]: row for row in rows("show modules") if "filename" in row}

    def test_register_show_describe_and_remove(self):
        self.assertIn("OK, 1 module added.", register("test1.lua"))

        module = self.modules()["test1.lua"]
        self.assertEqual(module["type"], "LUA")
        self.assertRegex(module["hash"], "^[0-9a-f]{40}$")
        self.assertIn("function foo()", aql("desc module test1.lua"))

        self.assertIn("OK, 1 module removed.", aql("remove module test1.lua"))
        self.assertNotIn("test1.lua", aql("show modules"))

    def test_show_modules_as_a_table(self):
        register("test1.lua")
        out = aql("show modules")

        self.assertIn('"test1.lua"', out)
        self.assertIn("| hash ", out)

    def test_register_a_missing_file(self):
        self.assertIn("Cannot open file /nonexistent/x.lua", aql("register module '/nonexistent/x.lua'"))

    def refused(self, path: str, error: str):
        """The file is refused, and aql goes on to the next command (TOOLS-4794)."""
        out = utils.run_aql(SERVER + ["-c", "register module '{}'; show modules".format(path)], timeout=60)
        text = out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

        self.assertGreaterEqual(out.returncode, 0, text)
        self.assertIn(error, text)
        self.assertIn("show modules", text)
        self.assertNotIn("1 module added", text)

    def test_register_a_device(self):
        """/dev/zero has no size, and was read past the end of a 0-byte buffer until aql crashed."""
        self.refused("/dev/zero", "Cannot register /dev/zero: not a regular file")

    def test_register_a_directory(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory)
        self.refused(directory, "Cannot register {}: not a regular file".format(directory))

    def test_register_an_empty_file(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory)
        path = os.path.join(directory, "empty.lua")
        open(path, "w").close()

        self.refused(path, "Cannot register {}: its size, 0 bytes, isn't from 1 to 16777216".format(path))

    def test_register_a_file_too_large(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory)
        path = os.path.join(directory, "huge.lua")

        # Sparse, so it takes no space.
        with open(path, "w") as f:
            f.truncate(16 * 1024 * 1024 + 1)

        self.refused(path, "Cannot register {}: its size, 16777217 bytes, isn't from 1 to 16777216".format(path))

    @parameterized.expand([("beyond_the_server", 129), ("beyond_the_buffer", 1100)])
    def test_describe_a_name_too_long(self, _, length):
        """The name was formatted into a 1024-byte buffer with no bound: 1006 characters aborted aql in
        __sprintf_chk, or overflowed the stack without FORTIFY_SOURCE (TOOLS-4794)."""
        name = "m" * (length - 4) + ".lua"
        out = utils.run_aql(SERVER + ["-c", "desc module {}; get timeout".format(name)], timeout=60)
        text = out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

        self.assertGreaterEqual(out.returncode, 0, text)
        self.assertIn("Module name is too long: ", text)
        self.assertIn("TIMEOUT = ", text)


class AggregateTest(unittest.TestCase):
    """A stream UDF runs on the server, and its last stage in aql, which loads the module from the Lua user path."""

    @classmethod
    def setUpClass(cls):
        for i in range(10):
            utils.as_client.put((NS, "agg", "k{}".format(i)), {"a": i, "n": i})

        utils.create_index("agg-n", "agg", "n", "numeric")
        register("test2.lua")

    @parameterized.expand(
        [
            ("scan", "aggregate test2.sum_even_a() on test.agg", [{"sum_even_a": 20}]),
            ("range_with_an_argument", "aggregate test2.sum_even_a_x(10) on test.agg where n between 0 and 5",
             [{"sum_even_a_x": 60}]),
            ("equality", "aggregate test2.even_a() on test.agg where n = 4", [{"even_a": 4}]),
        ]
    )
    def test_aggregate(self, _, command, expected):
        self.assertEqual(rows(command, ["-u", LUA]), expected)

    def test_aggregate_as_a_table(self):
        out = aql("aggregate test2.sum_even_a() on test.agg", ["-u", LUA])

        self.assertIn("| sum_even_a |", out)
        self.assertIn("| 20 ", out)
        self.assertIn("1 row in set", out)

    @parameterized.expand([("quoted", "'{}'".format(LUA)), ("unquoted", LUA)])
    def test_lua_userpath_setting(self, _, path):
        """An unquoted path once stopped at its first slash (TOOLS-4761)."""
        out = aql("set lua_userpath {}; aggregate test2.sum_even_a() on test.agg".format(path))
        self.assertIn("| 20 ", out)

    def test_aggregate_without_the_module_in_the_lua_user_path(self):
        out = aql("aggregate test2.sum_even_a() on test.agg", ["-u", utils.absolute_path("lua_c")])
        self.assertIn("UDF: Execution Error", out)

    def test_reset_lua_userpath_reaches_the_lua_config(self):
        """RESET once left the Lua config on the path it reset, where aql still found the module (TOOLS-4762)."""
        out = aql("set lua_userpath {}; aggregate test2.sum_even_a() on test.agg; reset lua_userpath; "
                  "aggregate test2.sum_even_a() on test.agg".format(LUA))

        self.assertEqual(out.count("| 20 "), 1, out)
        self.assertIn("UDF: Execution Error", out)


WARN = ["warn"]
DEBUG = ["warn", "info", "debug"]


class VerboseTest(unittest.TestCase):
    """VERBOSE sets the C client's log level, which a stream UDF's log lines show: aql runs the stream function too, for
    the last stage, and the client logs the lines from that run at its own level. SET VERBOSE TRUE sets DEBUG, and SET
    VERBOSE FALSE and RESET VERBOSE set WARN, as -v and no -v do. Guards TOOLS-4765, where they set TRACE and INFO."""

    @classmethod
    def setUpClass(cls):
        utils.as_client.put((NS, "levels", "k"), {"a": 1})
        register("log_levels.lua")

    def levels(self, commands: str, args=()) -> list:
        """The levels of the probe's lines that aql printed, from a run of the commands and then the probe."""
        out = aql(commands + "aggregate log_levels.probe() on test.levels", ["-u", LUA] + list(args))

        self.assertIn("| 1 ", out)
        return [level for level in ["warn", "info", "debug", "trace"] if "probe-" + level in out]

    @parameterized.expand(
        [
            ("not_verbose", [], "", WARN),
            ("verbose_option", ["-v"], "", DEBUG),
            ("set_true", [], "set verbose true; ", DEBUG),
            ("set_false", [], "set verbose false; ", WARN),
            ("set_false_after_the_option", ["-v"], "set verbose false; ", WARN),
            ("reset", [], "set verbose true; reset verbose; ", WARN),
            ("reset_after_the_option", ["-v"], "reset verbose; ", WARN),
        ]
    )
    def test_log_level(self, _, args, commands, expected):
        self.assertEqual(self.levels(commands, args), expected)


class BackgroundExecuteTest(unittest.TestCase):
    """EXECUTE without a primary key starts a job on the server, which applies the UDF to each record it reaches."""

    @classmethod
    def setUpClass(cls):
        for i in range(10):
            utils.as_client.put((NS, "bg", "k{}".format(i)), {"n": i})

        utils.create_index("bg-n", "bg", "n", "numeric")
        register("background.lua")

    def wait_for(self, bin: str, expected: dict):
        """Waits until the bin holds the expected value in each record, by n, and in no other record."""
        deadline = time.time() + 30
        found = None

        while time.time() < deadline:
            found = {bins["n"]: bins[bin] for _, _, bins in utils.as_client.query(NS, "bg").results() if bin in bins}

            if found == expected:
                return

            time.sleep(0.2)

        self.assertEqual(found, expected)

    def test_scan_job(self):
        out = aql("execute background.mark('scanned', 'yes') on test.bg")

        self.assertRegex(out, r"OK, Scan job \(\d+\) created\.")
        self.wait_for("scanned", {i: "yes" for i in range(10)})

    def test_query_job_over_a_range(self):
        out = aql("execute background.mark('ranged', 'yes') on test.bg where n between 2 and 4")

        self.assertRegex(out, r"OK, Query job \(\d+\) created\.")
        self.wait_for("ranged", {2: "yes", 3: "yes", 4: "yes"})

    def test_query_job_on_a_value(self):
        documents = utils.json_documents(
            aql("execute background.mark('matched', 'yes') on test.bg where n = 7", ["-o", "json"])
        )
        status = documents[-1][0][0]

        self.assertEqual(status["Status"], 0)
        self.assertTrue(re.fullmatch(r"Query job \(\d+\) created\.", status["Message"]), status)
        self.wait_for("matched", {7: "yes"})

    def test_query_job_without_an_index(self):
        self.assertIn("AEROSPIKE_ERR_INDEX_NOT_FOUND",
                      aql("execute background.mark('none', 'yes') on test.bg where nosuchbin = 1"))
