"""The checks of the aql security review (TOOLS-4752): config files, the TOML parser, the Secret Agent CA file
and secret values in output. No server or Secret Agent needed."""

import base64
import itertools
import os
import shutil
import tempfile
import unittest
import uuid
from unittest import mock

from parameterized import parameterized

import utils
from password_source_test import CONNECT_FAILED, UNREACHABLE
from secret_agent_test import agent_response, fake_agent, write

SECRET_PASSWORD = ["-U", "admin", "-P", "secrets:aql:pw"]
CA_FILE_MAX = 1024 * 1024


def not_asking(path: str, opt: str = "--password") -> str:
    return "{}: not asking the secret agent for secrets:aql:pw, because config file {} was skipped\n".format(opt, path)


class ConfigFileTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp()
        cls.addClassCleanup(shutil.rmtree, cls.dir)
        # An empty HOME, so the user's own ~/.aerospike/astools.conf stays out of it.
        cls.home = os.path.join(cls.dir, "home")
        os.mkdir(cls.home)

    def path(self, name: str) -> str:
        return os.path.join(self.dir, "{}-{}".format(uuid.uuid4().hex, name))

    def config(self, content: str) -> str:
        path = self.path("astools.conf")
        write(path, content)
        return path

    def run_aql(self, args, home=None, cwd=None, unset_home=False, timeout=30) -> tuple[int, str]:
        env = dict(os.environ, HOME=home or self.home)

        if unset_home:
            del env["HOME"]

        out = utils.run_aql(args + UNREACHABLE, timeout=timeout, cwd=cwd, env=env)
        return out.returncode, out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

    def answering_agent(self) -> tuple[str, list]:
        requests = []
        return fake_agent(self, agent_response("s3cret"), requests), requests

    def include_directory(self, files: dict[str, str]) -> str:
        directory = tempfile.mkdtemp(dir=self.dir)

        for name, content in files.items():
            write(os.path.join(directory, name), content)

        return directory

    def run_with_include_directory(self, directory: str, args=SECRET_PASSWORD) -> tuple[int, str, list]:
        port, requests = self.answering_agent()
        config = self.config('[secret-agent]\nsa-port = {}\n[include]\ndirectory = "{}"\n'.format(port, directory))
        rc, out = self.run_aql(["--only-config-file", config] + args)
        return rc, out, requests

    # A config file that must be read.

    @parameterized.expand([("config_file", "--config-file"), ("only_config_file", "--only-config-file")])
    def test_missing_named_file_stops(self, _, opt):
        missing = self.path("missing.conf")
        rc, out = self.run_aql([opt, missing])

        self.assertNotEqual(rc, 0)
        self.assertIn("Error: cannot read config file {}: No such file or directory\n".format(missing), out)
        self.assertNotIn(CONNECT_FAILED, out)

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_named_file_stops(self):
        path = self.path("astools.conf")
        write(path, "", mode=0o000)
        rc, out = self.run_aql(["--config-file", path])

        self.assertNotEqual(rc, 0)
        self.assertIn("Error: cannot read config file {}: Permission denied\n".format(path), out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_missing_include_file_stops(self):
        missing = self.path("missing.conf")
        config = self.config('[include]\nfile = "{}"\n'.format(missing))
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertNotEqual(rc, 0)
        self.assertIn("Error: cannot read config file {}: No such file or directory\n".format(missing), out)
        self.assertIn("Error in config file [0:{}]\n".format(config), out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_missing_include_directory_stops(self):
        missing = self.path("missing.d")
        config = self.config('[include]\ndirectory = "{}"\n'.format(missing))
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertNotEqual(rc, 0)
        self.assertIn("Failed to open directory {}: No such file or directory\n".format(missing), out)
        self.assertNotIn(CONNECT_FAILED, out)

    # A file skipped in an include directory.

    def assert_refused(self, path: str, rc: int, out: str, requests: list):
        self.assertNotEqual(rc, 0)
        self.assertEqual(requests, [])
        self.assertIn(not_asking(path), out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_file_that_does_not_parse_refuses_secrets(self):
        directory = self.include_directory({"agent.conf": '[secret-agent]\nsa-ca-file = "/x.pem"\n[no\n'})
        path = os.path.join(directory, "agent.conf")
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertIn("Skipped config file {}\n".format(path), out)
        self.assert_refused(path, rc, out, requests)

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_file_refuses_secrets(self):
        directory = self.include_directory({})
        path = os.path.join(directory, "agent.conf")
        write(path, '[secret-agent]\nsa-ca-file = "/x.pem"\n', mode=0o000)
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertIn("Skipped config file {}: Permission denied\n".format(path), out)
        self.assert_refused(path, rc, out, requests)

    def test_broken_link_refuses_secrets(self):
        directory = self.include_directory({})
        path = os.path.join(directory, "agent.conf")
        os.symlink(self.path("missing.conf"), path)
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertIn("Skipped config file {}: No such file or directory\n".format(path), out)
        self.assert_refused(path, rc, out, requests)

    def test_file_whose_include_is_not_reached_refuses_secrets(self):
        """The included file may hold the agent's settings, and an error before [include] leaves it unread."""
        included = self.config('[secret-agent]\nsa-ca-file = "/x.pem"\n')
        directory = self.include_directory(
            {"agent.conf": '[cluster]\nunknown-key = 1\n[include]\nfile = "{}"\n'.format(included)}
        )
        path = os.path.join(directory, "agent.conf")
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertIn("Skipped config file {}\n".format(path), out)
        self.assert_refused(path, rc, out, requests)

    def test_file_whose_agent_section_was_read_does_not_refuse_secrets(self):
        """A shared astools.conf with a key aql doesn't know, such as asbackup's, still gives aql its agent."""
        directory = self.include_directory({"shared.conf": "[cluster]\nuse-services-alternate = true\n"})
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertIn("Skipped config file {}\n".format(os.path.join(directory, "shared.conf")), out)
        self.assertNotIn("not asking", out)
        self.assertEqual(len(requests), 1, out)
        self.assertIn(CONNECT_FAILED, out)

    @parameterized.expand(
        [
            ("b64", ["-P", "b64:" + base64.b64encode(b"s3cret").decode()]),
            ("env", ["-P", "env:AQL_TEST_SHORT_PW"]),
            ("literal", ["-P", "s3cret"]),
        ]
    )
    def test_other_password_forms_work_after_a_skipped_file(self, _, args):
        directory = self.include_directory({"agent.conf": "[no\n"})

        with mock.patch.dict(os.environ, {"AQL_TEST_SHORT_PW": "s3cret"}):
            rc, out, requests = self.run_with_include_directory(directory, ["-U", "admin"] + args)

        self.assertNotIn("not asking", out)
        self.assertEqual(requests, [])
        self.assertIn(CONNECT_FAILED, out)

    # HOME.

    def test_unset_home_reads_no_file_from_the_current_directory(self):
        """printf turns a NULL HOME into "(null)", which made the user file a path in the current directory."""
        cwd = tempfile.mkdtemp(dir=self.dir)
        os.makedirs(os.path.join(cwd, "(null)", ".aerospike"))
        write(os.path.join(cwd, "(null)", ".aerospike", "astools.conf"), "[no\n")
        rc, out = self.run_aql([], cwd=cwd, unset_home=True)

        self.assertNotIn("Parse error", out)
        self.assertIn(CONNECT_FAILED, out)

    def test_long_home_is_read_whole(self):
        """A path over 127 bytes was cut short, and the cut path read instead."""
        home = os.path.join(self.dir, "h" * 150)
        os.makedirs(os.path.join(home, ".aerospike"))
        path = os.path.join(home, ".aerospike", "astools.conf")
        write(path, "[no\n")
        rc, out = self.run_aql([], home=home)

        self.assertNotEqual(rc, 0)
        self.assertIn("in file [0:{}]\n".format(path), out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_home_too_long_for_a_path_stops(self):
        rc, out = self.run_aql([], home="/" + "h" * 5000)

        self.assertNotEqual(rc, 0)
        self.assertIn("HOME is too long\n", out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_home_too_long_is_ignored_without_config_files(self):
        rc, out = self.run_aql(["--no-config-file"], home="/" + "h" * 5000)

        self.assertNotIn("HOME is too long", out)
        self.assertIn(CONNECT_FAILED, out)

    # The TOML parser.

    def assert_parse_error(self, content: str, error: str):
        config = self.config(content)
        rc, out = self.run_aql(["--only-config-file", config], timeout=10)

        self.assertNotEqual(rc, 0)
        self.assertIn("Parse error `{}` in file [0:{}]\n".format(error, config), out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_unclosed_array_is_a_parse_error(self):
        """At the end of the file the parser read the same newline forever."""
        self.assert_parse_error("[aql]\nx = [\n", "line 3: syntax error")

    @parameterized.expand([("closed", "]" * 100_000), ("unclosed", "")])
    def test_deep_nesting_is_a_parse_error(self, _, close):
        """Each level recursed, until the stack ran out."""
        self.assert_parse_error("[aql]\nx = {}{}\n".format("[" * 100_000, close), "line 2: nested too deep")

    def test_shallow_nesting_parses(self):
        config = self.config("[aql]\nx = {}{}\n".format("[" * 50, "]" * 50))
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertNotIn("Parse error", out)
        self.assertIn(CONNECT_FAILED, out)

    def test_every_spelling_of_a_key_is_read(self):
        """Keys match in any case, so all 256 spellings of "password" are one key to aql but 256 to TOML. The
        loop over a section's keys counted in 8 bits, and went back to the first key forever."""
        lines = ["[cluster]"]

        for upper in itertools.product([False, True], repeat=len("password")):
            lines.append('{} = "x"'.format("".join(c.upper() if u else c for c, u in zip("password", upper))))

        config = self.config("\n".join(lines) + "\n")
        rc, out = self.run_aql(["--only-config-file", config], timeout=10)

        self.assertNotIn("Parse error", out)
        self.assertIn(CONNECT_FAILED, out)

    def assert_connects_to_its_host(self, content: str):
        """The file parses, and aql tries the host and port its [cluster] section names: 127.0.0.1, port 1."""
        config = self.config(content)
        out = utils.run_aql(["--only-config-file", config, "-c", "show namespaces"], timeout=30,
                            env=dict(os.environ, HOME=self.home))
        text = out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

        self.assertNotIn("Parse error", text)
        self.assertIn("Socket connect failed: 127.0.0.1:1", text)

    def test_unicode_escapes_in_a_string(self):
        self.assert_connects_to_its_host('[cluster]\nhost = "\\u0031\\u0032\\u0037.0.0.\\U00000031"\nport = 1\n')

    def test_line_ending_backslash_in_a_multi_line_string(self):
        self.assert_connects_to_its_host('[cluster]\nhost = """127.0.\\\n      0.1"""\nport = 1\n')

    def test_arrays_of_tables(self):
        self.assert_connects_to_its_host('[[extra]]\na = 1\n[[extra]]\na = 2\n[cluster]\nhost = "127.0.0.1"\nport = 1\n')

    def test_inline_tables(self):
        self.assert_connects_to_its_host(
            '[aql]\nx = { a = 1, b = { c = "d" } }\n[cluster]\nhost = "127.0.0.1"\nport = 1\n'
        )

    def test_deep_inline_tables_are_a_parse_error(self):
        self.assert_parse_error("[aql]\nx = {}1{}\n".format("{a = " * 100_000, "}" * 100_000), "line 2: nested too deep")

    def test_bad_unicode_escape_is_a_parse_error(self):
        self.assert_parse_error('[cluster]\nhost = "\\uZZZZ"\n', "line 2: expect hex char")

    @parameterized.expand(
        [
            ("cluster_port", '[cluster]\nport = "abc"\n', "Invalid parameter value for `port` in `cluster` section."),
            ("aql_timeout", '[aql]\ntimeout = "slow"\n', "Invalid parameter value for `timeout` in `aql` section"),
            ("aql_outputtypes", "[aql]\noutputtypes = 1\n", "Invalid parameter value for `outputtypes` in `aql` section"),
            ("aql_blob_limit_negative", "[aql]\nblob-limit = -1\n", "Invalid parameter value for `blob-limit` in `aql` section"),
            ("aql_blob_limit_string", '[aql]\nblob-limit = "32"\n', "Invalid parameter value for `blob-limit` in `aql` section"),
            # TOOLS-4761: a number beyond its option's range once wrapped around.
            ("cluster_port_beyond_an_int", "[cluster]\nport = 4294967297\n",
             "Invalid parameter value for `port` in `cluster` section."),
            ("cluster_port_beyond_a_port", "[cluster]\nport = 65537\n",
             "Invalid parameter value for `port` in `cluster` section."),
            ("cluster_port_zero", "[cluster]\nport = 0\n", "Invalid parameter value for `port` in `cluster` section."),
            ("aql_timeout_beyond_an_int", "[aql]\ntimeout = 2147483648\n",
             "Invalid parameter value for `timeout` in `aql` section"),
            ("aql_socket_timeout_below_an_int", "[aql]\nsocket-timeout = -2147483649\n",
             "Invalid parameter value for `socket-timeout` in `aql` section"),
            ("aql_threadpoolsize_beyond_an_int", "[aql]\nthreadpoolsize = 4294967300\n",
             "Invalid parameter value for `threadpoolsize` in `aql` section"),
            # TOOLS-4762: a path longer than the C client's Lua config holds once overran it.
            ("aql_udfuser_too_long", '[aql]\nudfuser = "/{}"\n'.format("d" * 255),
             "Invalid parameter value for `udfuser` in `aql` section: path is longer than 255 bytes"),
        ]
    )
    def test_value_of_the_wrong_type_stops(self, _, content, error):
        config = self.config(content)
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertNotEqual(rc, 0)
        self.assertIn(error, out)
        self.assertNotIn(CONNECT_FAILED, out)

    # Numbers and paths on the command line (TOOLS-4762). atoi() read text as 0 and wrapped a number around, and a
    # UDF user path longer than the C client's Lua config holds overran it.

    @parameterized.expand(
        [
            ("port_text", ["-p", "abc"], "--port", "abc", "1 to 65535"),
            ("port_beyond_a_port", ["--port", "75536"], "--port", "75536", "1 to 65535"),
            ("port_zero", ["-p", "0"], "--port", "0", "1 to 65535"),
            ("port_trailing_text", ["-p", "3000x"], "--port", "3000x", "1 to 65535"),
            ("timeout_text", ["-T", "slow"], "--timeout", "slow", "-2147483648 to 2147483647"),
            ("timeout_beyond_an_int", ["--timeout", "2147483648"], "--timeout", "2147483648",
             "-2147483648 to 2147483647"),
            ("socket_timeout_text", ["--socket-timeout", "abc"], "--socket-timeout", "abc",
             "-2147483648 to 2147483647"),
            ("socket_timeout_below_an_int", ["--socket-timeout", "-2147483649"], "--socket-timeout", "-2147483649",
             "-2147483648 to 2147483647"),
            ("threadpoolsize_text", ["-z", "4x"], "--threadpoolsize", "4x", "-2147483648 to 2147483647"),
            ("threadpoolsize_empty", ["--threadpoolsize", ""], "--threadpoolsize", "", "-2147483648 to 2147483647"),
        ]
    )
    def test_number_option_that_is_not_in_range_stops(self, _, args, opt, value, expected):
        rc, out = self.run_aql(["--no-config-file"] + args)

        self.assertNotEqual(rc, 0)
        self.assertIn('{}: invalid value "{}", expected an integer from {}\n'.format(opt, value, expected), out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_udfuser_too_long_stops(self):
        rc, out = self.run_aql(["--no-config-file", "-u", "/" + "d" * 255])

        self.assertNotEqual(rc, 0)
        self.assertIn("--udfuser: path is longer than 255 bytes\n", out)
        self.assertNotIn(CONNECT_FAILED, out)

    @parameterized.expand([("option", False), ("config_file", True)])
    def test_udfuser_of_255_bytes_is_taken(self, _, in_config_file):
        path = "/" + "d" * 254
        args = ["--only-config-file", self.config('[aql]\nudfuser = "{}"\n'.format(path))] if in_config_file \
            else ["--no-config-file", "-u", path]
        rc, out = self.run_aql(args)

        self.assertIn(CONNECT_FAILED, out)
        self.assertNotIn("longer than", out)

    # The Secret Agent's CA file.

    def run_with_ca_file(self, ca_file: str) -> tuple[int, str, list]:
        port, requests = self.answering_agent()
        rc, out = self.run_aql(["--no-config-file", "--sa-port", port, "--sa-ca-file", ca_file] + SECRET_PASSWORD)
        return rc, out, requests

    def test_ca_file_over_the_limit_is_refused(self):
        path = self.path("ca.pem")
        write(path, "x" * (CA_FILE_MAX + 1))
        rc, out, requests = self.run_with_ca_file(path)

        self.assertNotEqual(rc, 0)
        self.assertIn("--sa-ca-file: CA file {} is larger than {} bytes\n".format(path, CA_FILE_MAX), out)
        self.assertEqual(requests, [])

    def test_endless_ca_file_is_refused(self):
        """/dev/zero was read until memory ran out."""
        rc, out, requests = self.run_with_ca_file("/dev/zero")

        self.assertNotEqual(rc, 0)
        self.assertIn("--sa-ca-file: CA file /dev/zero is larger than {} bytes\n".format(CA_FILE_MAX), out)
        self.assertEqual(requests, [])

    def test_ca_file_at_the_limit_is_read(self):
        path = self.path("ca.pem")
        write(path, "x" * CA_FILE_MAX)
        rc, out, requests = self.run_with_ca_file(path)

        self.assertNotIn("larger than", out)
        self.assertIn("--password: secret agent request for secrets:aql:pw failed", out)

    # Secret values in output.

    @parameterized.expand(
        [
            ("b64", "b64:{b64}"),
            ("invalid_b64", "b64:{b64}!"),
            ("env", "env:AQL_TEST_LONG_PW"),
            ("env_b64", "env-b64:AQL_TEST_LONG_PW_B64"),
            ("file", "file:{file}"),
        ]
    )
    def test_secret_value_is_never_printed(self, _, form):
        """Each value is over the 63-byte limit, so aql reports an error about it, but must not show it."""
        value = "secret-value-" + "0" * 60
        b64 = base64.b64encode(value.encode()).decode()
        path = self.path("long.pw")
        write(path, value + "\n")
        env = {"AQL_TEST_LONG_PW": value, "AQL_TEST_LONG_PW_B64": b64}

        with mock.patch.dict(os.environ, env):
            rc, out = self.run_aql(
                ["--no-config-file", "-v", "-U", "admin", "-P", form.format(b64=b64, file=path)]
            )

        self.assertNotEqual(rc, 0)
        self.assertIn("--password: ", out)
        self.assertNotIn("secret-value", out)
        self.assertNotIn(b64, out)

    def test_secret_agent_value_is_never_printed(self):
        value = "secret-value-" + "0" * 60
        requests = []
        port = fake_agent(self, agent_response(value), requests)
        rc, out = self.run_aql(["--no-config-file", "-v", "--sa-port", port] + SECRET_PASSWORD)

        self.assertEqual(len(requests), 1, out)
        self.assertIn("--password: value from secrets:aql:pw is longer than 63 bytes\n", out)
        self.assertNotIn("secret-value", out)
        self.assertNotIn(base64.b64encode(value.encode()).decode(), out)

    # Help.

    def test_help_says_instance_sections_replace_the_default(self):
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn(
            "                      sections cluster_a, aql_a, secret-agent_a is read.\n"
            "                      aql_a and secret-agent_a replace aql and secret-agent whole: repeat\n"
            "                      every key they need, sa-ca-file above all.\n",
            out,
        )
