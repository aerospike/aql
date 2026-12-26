# Copyright 2023 Aerospike
# SPDX-License-Identifier: Apache-2.0

import os
import sys
import time
import unittest
from parameterized import parameterized
import utils

as_client = None

class SelectPositiveTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.ips = utils.run_containers(utils.SET_NAME, 1, version=utils.AEROSPIKE_VERSION)
        cls.addClassCleanup(lambda: utils.shutdown_containers(utils.SET_NAME))
        utils.create_client((cls.ips[0], utils.PORT))
        utils.populate_db(utils.SET_NAME)
        utils.create_sindex("a-str-index", "string", "test", "a-str", set_=utils.SET_NAME)
        utils.create_sindex("b-str-index", "string", "test", "b-str", set_=utils.SET_NAME)
        utils.create_sindex("a-int-index", "numeric", "test", "a-int", set_=utils.SET_NAME)
        utils.create_sindex("b-int-index", "numeric", "test", "b-int", set_=utils.SET_NAME)
        utils.create_sindex("mix-int-index", "numeric", "test", "int-str-mix", set_=utils.SET_NAME)
        utils.create_sindex("mix-str-index", "string", "test", "int-str-mix", set_=utils.SET_NAME)
        utils.create_sindex("a-int-index-no-set", "numeric", "test", "a-int")
        utils.create_sindex("b-int-index-no-set", "numeric", "test", "b-int")

    @parameterized.expand(
        [
            (
                "select * from test.{}".format(utils.SET_NAME),
                "100 rows in set",
            ),
            (
                "select * from test.{}".format(utils.SET_NAME),
                "100 rows in set",
            ),
        ]
    )
    def test_select(self, cmd, check_str):
        output = utils.run_aql(
            ["-h", self.ips[0], "-p", str(utils.PORT), "-c", cmd]
        )
        self.assertEqual(output.returncode, 0)
        self.assertRegex(str(output.stdout), check_str)

    @parameterized.expand(
        [
            (
                "select * from test.{} where a-int = 0".format(utils.SET_NAME),
                "20 rows in set",
            ),
            (
                "select * from test.{} where a-int = 0".format(utils.SET_NAME),
                "20 rows in set",
            ),
        ]
    )
    def test_select_where(self, cmd, check_str):
        output = utils.run_aql(
            [
                "-h",
                self.ips[0],
                "-p",
                str(utils.PORT),
                "-c",
                cmd,
            ]
        )
        self.assertEqual(output.returncode, 0)
        self.assertRegex(str(output.stdout), check_str)

    @parameterized.expand(
        [
            (
                "select * from test.{} limit 9".format(utils.SET_NAME),
                "9 rows in set",
            ),
            (
                "select * from test.{} limit 9".format(utils.SET_NAME),
                "9 rows in set",
            ),
        ]
    )
    def test_select_limit(self, cmd, check_str):
        output = utils.run_aql(
            ["-h", self.ips[0], "-p", str(utils.PORT), "-c", cmd]
        )
        self.assertEqual(output.returncode, 0)
        self.assertRegex(str(output.stdout), check_str)

    @parameterized.expand(
        [
            (
                "select * from test.{} where a-int = 0 limit 9".format(utils.SET_NAME),
                "9 rows in set",
            ),
            (
                "select * from test.{} where a-int = 0 limit 9".format(utils.SET_NAME),
                "9 rows in set",
            ),
            (
                "select * from test.{} limit 9 where a-int = 0 ".format(utils.SET_NAME),
                "9 rows in set",
            ),
        ]
    )
    def test_select_where_limit(self, cmd, check_str):
        output = utils.run_aql(
            [
                "-h",
                self.ips[0],
                "-p",
                str(utils.PORT),
                "-c",
                cmd,
            ]
        )
        self.assertEqual(output.returncode, 0)
        self.assertRegex(str(output.stdout), check_str)

    @parameterized.expand(
        [
            (
                "select * from test.{} where a-int = 0 and int = 0".format(utils.SET_NAME),
                "20 rows in set",
            ),
            (
                "select * from test.{} where int = 0 and a-int = 0".format(utils.SET_NAME),
                "20 rows in set",
            ),
            (
                "select * from test.{} where a-int = 0 and b-int = 5".format(utils.SET_NAME),
                "10 rows in set",
            ),
            (
                'select * from test.{} where b-str = "0" and a-str = "5"'.format(
                    utils.SET_NAME
                ),
                "10 rows in set",
            ),
            (
                'select * from test.{} where b-str = "0" and b-int = 5'.format(
                    utils.SET_NAME
                ),
                "10 rows in set",
            ),
            (
                'select * from test.{} where b-int = 5 and b-str = "5"'.format(
                    utils.SET_NAME
                ),
                "0 rows in set",
            ),
            (
                'select * from test.{} where int-str-mix = "4" and b-int = 9'.format(
                    utils.SET_NAME
                ),
                "2 rows in set",
            ),
            (
                'select * from test.{} where b-str = "0" and int-str-mix = 5'.format(
                    utils.SET_NAME
                ),
                "8 rows in set",
            ),
        ]
    )
    def test_select_double_where_table(self, cmd, check_str):
        output = utils.run_aql(
            [
                "-h",
                self.ips[0],
                "-p",
                str(utils.PORT),
                "-c",
                cmd,
            ]
        )
        self.assertEqual(output.returncode, 0)
        self.assertRegex(str(output.stdout), check_str)
        
    @parameterized.expand(
        [
            (
                "set output json; select * from test.{} where a-int = 0 and int = 0".format(utils.SET_NAME),
                20,
                ("a-int", 0),
                ("int", 0)
            ),
            (
                "set output json; select * from test.{} where int = 0 and a-int = 0".format(utils.SET_NAME),
                20,
                ("a-int", 0),
                ("int", 0)
            ),
            (
                "set output json; select * from test.{} where a-int = 0 and b-int = 5".format(utils.SET_NAME),
                10,
                ("a-int", 0),
                ("b-int", 5)
            ),
            (
                'set output json; select * from test.{} where b-str = "0" and a-str = "5"'.format(
                    utils.SET_NAME
                ),
                10,
                ("b-str", "0"),
                ("a-str", "5")
            ),
            (
                'set output json; select * from test.{} where b-str = "0" and b-int = 5'.format(
                    utils.SET_NAME
                ),
                10,
                ("b-str", "0"),
                ("b-int", 5)
            ),
        ]
    )
    def test_select_double_where_json(self, cmd, row_count, col_1_val, col_2_val):
        output = utils.run_aql(
            [
                "-h",
                self.ips[0],
                "-p",
                str(utils.PORT),
                "-c",
                cmd,
            ]
        )
        self.assertEqual(output.returncode, 0)
        json_out = utils.parse_json_output(output.stdout)
        print(json_out)

        rows = json_out[0]
        status = json_out[1]

        self.assertEqual(len(rows), row_count)

        for row in rows[:-1]:
            val1 = row[col_1_val[0]]
            val2 = row[col_2_val[0]]
            self.assertEqual(val1, col_1_val[1])
            self.assertEqual(val2, col_2_val[1])

        self.assertEqual(status[0]["Status"], 0)

    @parameterized.expand(
        [
            (
                "select * from test.{} where a-int = 0 and int = 0 limit 10".format(
                    utils.SET_NAME
                ),
                "10 rows in set",
            ),
            (
                "select * from test.{} where int = 0 and a-int = 0 limit 5".format(
                    utils.SET_NAME
                ),
                "5 rows in set",
            ),
            (
                "select * from test.{} where a-int = 0 and b-int = 5 limit 2".format(
                    utils.SET_NAME
                ),
                "2 rows in set",
            ),
            (
                'select * from test.{} where b-str = "0" and a-str = "5" limit 7'.format(
                    utils.SET_NAME
                ),
                "7 rows in set",
            ),
            (
                'select * from test.{} where b-str = "0" and b-int = 5 limit 7'.format(
                    utils.SET_NAME
                ),
                "7 rows in set",
            ),
            (
                'select * from test.{} where b-int = 5 and b-str = "5" limit 0'.format(
                    utils.SET_NAME
                ),
                "0 rows in set",
            ),
        ]
    )
    def test_select_double_where_limit(self, cmd, check_str):
        output = utils.run_aql(
            [
                "-h",
                self.ips[0],
                "-p",
                str(utils.PORT),
                "-c",
                cmd,
            ]
        )
        self.assertEqual(output.returncode, 0)
        self.assertRegex(str(output.stdout), check_str)


    @parameterized.expand(
        [
            # A query counted its limit in an int, which 2^32 wrapped to 0 (TOOLS-4794).
            ("query", "select * from test.{} where a-int = 0 limit 4294967296", "20 rows in set"),
            ("scan", "select * from test.{} limit 9999999999", "100 rows in set"),
        ]
    )
    def test_limit_beyond_an_int(self, _, cmd, check_str):
        output = utils.run_aql(["-h", self.ips[0], "-p", str(utils.PORT), "-c", cmd.format(utils.SET_NAME)])

        self.assertEqual(output.returncode, 0)
        self.assertIn(check_str, output.stdout.decode())


# Fills malloc'd memory, so freeing a struct that was never written crashes instead of passing by chance:
# MALLOC_PERTURB_ on glibc, MallocPreScribble on macOS.
SCRIBBLED = dict(os.environ, MALLOC_PERTURB_="251", MallocPreScribble="1", MallocScribble="1")


class SelectNegativeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.ips = utils.run_containers(utils.SET_NAME, 1, version=utils.AEROSPIKE_VERSION)
        cls.addClassCleanup(lambda: utils.shutdown_containers(utils.SET_NAME))
        utils.create_client((cls.ips[0], utils.PORT))
        utils.create_sindex("b-int-index", "numeric", "test", "b", utils.SET_NAME)

    @parameterized.expand(
        [
            ("select *", "Syntax error near token -  '*'"),
            ("select * from test.testset where", "Syntax error near token -  'where'"),
            ("select * from test.testset limit", "Syntax error near token -  'limit'"),
            (
                "select * from test.testset where a = 5 limit",
                "Syntax error near token -  'limit'",
            ),
            (
                "select * from test.testset limit 5.5",
                "Unsupported command format with token -  '5.5'",
            ),
            (
                "select * from test.testset where a = 5 limit true",
                "Unsupported command format with token -  'true'",
            ),
            (
                "select * from test.testset where a between 1 and 2 and b = 3",
                "Double where clause only supports '=' expressions.",
            ),
            (
                "select * from test.testset where b = 3 and a between 1 and 2",
                "Double where clause only supports '=' expressions.",
            ),
            (
                "select * from test.testset in list  where b = 3 and a = 3",
                '"IN <indextype>" not supported with double where clause.',
            ),
            (
                "select * from test.testset where b = 3 and a = 3",
                "Error: at least one bin needs a secondary index defined",
            ),
            (
                "select * from test.testset where b = 3 and a = 3",
                "Error: at least one bin needs a secondary index defined",
            ),
            (
                "select * from test.{} where b = 3 and a = 3.3".format(utils.SET_NAME),
                "Error: Equality match is only available for int and string bins",
            ),
        ]
    )
    def test_select_syntax_error(self, cmd, assert_str):
        output = utils.run_aql(["-h", self.ips[0], "-p", str(utils.PORT), "-c", cmd])
        self.assertEqual(output.returncode, 0)
        print(str(output.stderr))
        self.assertTrue(assert_str in output.stderr.decode(sys.stdout.encoding))

    def run_then_get(self, cmd: str) -> str:
        """Runs the command and then GET TIMEOUT, in one -c, with malloc'd memory scribbled. The GET shows aql went
        on after the error."""
        output = utils.run_aql(
            ["--no-config-file", "-h", self.ips[0], "-p", str(utils.PORT), "-c", cmd + "; get timeout"],
            timeout=60, env=SCRIBBLED,
        )
        text = output.stdout.decode(errors="replace") + output.stderr.decode(errors="replace")

        # A negative code is a signal, as a crash in free().
        self.assertGreaterEqual(output.returncode, 0, text)
        self.assertIn("TIMEOUT = 1000", text)
        return text

    @parameterized.expand(
        [
            # The second clause was malloc'd and never zeroed, so a clause that stopped part-way freed garbage
            # (TOOLS-4794).
            ("unfinished", "select * from test.testset where a = 1 and", "Syntax error"),
            ("cast_that_fails", "select * from test.testset where a = 1 and b = INT('x')", "Cannot cast"),
            ("int_beyond_int64", "select * from test.testset where a = 1 and b = 99999999999999999999",
             "outside the int64 range"),
            ("trailing_limit", "select * from test.testset where a = 1 and b = INT('x') limit 5", "Cannot cast"),
            # The error named the double where clause, though the operator was '=' (TOOLS-4794).
            ("cast_that_doesnt_parse", "select * from test.testset where a = 1 and b = INT(5 limit 5",
             "Unsupported command format with token"),
        ]
    )
    def test_second_where_clause_that_fails(self, _, cmd, error):
        text = self.run_then_get(cmd)

        self.assertIn(error, text)

    def test_second_where_clause_with_another_operator(self):
        """The struct is freed here too; it leaked (TOOLS-4794)."""
        self.assertIn("Double where clause only supports '=' expressions.",
                      self.run_then_get("select * from test.testset where a = 1 and b between 1 and 3"))

    @parameterized.expand(
        [
            # The LIMIT value was malloc'd and never zeroed, so a value that failed freed garbage, and the struct
            # leaked (TOOLS-4794).
            ("empty_cast", "select * from test.testset limit INT('')", "Cannot cast"),
            ("beyond_int64", "select * from test.testset limit 99999999999999999999", "outside the int64 range"),
            ("string", "select * from test.testset limit 'abc'", "Unsupported command format"),
            ("where_after_limit", "select * from test.testset limit 5 where", "Syntax error"),
        ]
    )
    def test_limit_that_fails(self, _, cmd, error):
        self.assertIn(error, self.run_then_get(cmd))

    @parameterized.expand(
        [
            # A scan took a negative LIMIT as no limit, and a query as none (TOOLS-4794).
            ("scan", "select * from test.testset limit -5", "-5"),
            ("scan_minus_1", "select * from test.testset limit -1", "-1"),
            ("query", "select * from test.testset where b = 1 limit -5", "-5"),
        ]
    )
    def test_negative_limit_is_refused(self, _, cmd, value):
        text = self.run_then_get(cmd)

        self.assertIn("LIMIT must be 0 or more: {}".format(value), text)
        self.assertNotIn("rows in set", text.split("get timeout")[0])
