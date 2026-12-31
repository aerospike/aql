# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

"""The checks of the aql security review (TOOLS-4752): config files, the TOML parser, the Secret Agent CA file
and secret values in output. No server or Secret Agent needed."""

import base64
import functools
import itertools
import json
import os
import re
import shutil
import socket
import tempfile
import threading
import time
import unittest
import uuid
from unittest import mock

from parameterized import parameterized

import utils
from password_source_test import CONNECT_FAILED, UNREACHABLE, make_key
from secret_agent_test import agent_response, b64, closed_port, fake_agent, make_ca, make_leaf, write

SECRET_PASSWORD = ["-U", "admin", "-P", "secrets:aql:pw"]
CA_FILE_MAX = 1024 * 1024
# What the sample's tls-keyfile-password = "b64:cGFzc3dvcmQ=" decodes to.
SAMPLE_PASSWORD = "password"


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

    def test_sample_offers_blob_limit(self):
        """The [aql] section of astools.conf.sample offers blob-limit, and aql reads it uncommented (TOOLS-4794)."""
        with open(utils.absolute_path("..", "pkg", "astools.conf.sample")) as f:
            sample = f.read()

        aql = sample[sample.index("\n[aql]\n"):sample.index("\n[aql_secure]\n")]
        line = next(line for line in aql.splitlines() if line.startswith("# blob-limit = "))
        rc, out = self.run_aql(["--only-config-file", self.config("[aql]\n" + line[2:] + "\n")])

        self.assertIn(CONNECT_FAILED, out)
        self.assertNotIn("Unknown parameter", out)

    def sample_settings(self) -> list[tuple[str, str, str]]:
        """The settings astools.conf.sample offers behind a '# ', as (section, name, line)."""
        settings, section = [], None

        with open(utils.absolute_path("..", "pkg", "astools.conf.sample")) as f:
            for line in f:
                if line.startswith("["):
                    section = line.strip()[1:-1]
                elif match := re.match(r"# (([a-z-]+) *=.*)", line):
                    settings.append((section, match[2], match[1]))

        return settings

    @functools.cached_property
    def sample_files(self) -> dict[str, str]:
        """What stands in for the files the sample names, and an encrypted key."""
        ca = make_ca(self.dir, "sample-ca")
        cert, key = make_leaf(self.dir, "sample-leaf", ca, "IP:127.0.0.1", usage="serverAuth,clientAuth")
        files = {"tls-cafile": ca, "sa-ca-file": ca, "tls-capath": self.dir, "tls-certfile": cert, "tls-keyfile": key,
                 "encrypted-key": self.path("key.pem"), "password-file": self.path("password")}
        make_key(files["encrypted-key"], SAMPLE_PASSWORD)
        write(files["password-file"], SAMPLE_PASSWORD + "\n")
        return files

    def sample_setting_error(self, section: str, name: str, line: str) -> str | None:
        """Runs aql with one line of the sample and what aql needs to use its value: a user for a password, TLS for
        the TLS settings, an agent for a secret. Returns what aql printed if the line didn't work."""
        files, value = self.sample_files, line.split("=", 1)[1].strip().split("  ")[0].strip('"')
        instance = section.partition("_")[2]
        cluster, agent, requests, target = "", "", [], UNREACHABLE

        # A path in the sample is an example: another file is in its place.
        if name in files:
            line = line.replace(value, files[name])
        elif value.startswith("file:"):
            line = line.replace(value, "file:" + files["password-file"])

        if name == "host":
            line, target = re.sub(r":\d+\"", ':1"', line), UNREACHABLE[4:]
        elif name == "user":
            cluster = 'password = "pw"\n'
        elif name == "password" and value:
            cluster = 'user = "admin"\n'
        elif name == "auth":
            cluster = "tls-enable = true\n"
        elif name.startswith("tls-") and name != "tls-enable":
            cluster = "tls-enable = true\n"

            if name == "tls-keyfile-password":
                cluster += 'tls-keyfile = "{}"\n'.format(files["encrypted-key" if value else "tls-keyfile"])
            elif name == "tls-keyfile":
                cluster += 'tls-certfile = "{}"\n'.format(files["tls-certfile"])
            elif name == "tls-certfile":
                cluster += 'tls-keyfile = "{}"\n'.format(files["tls-keyfile"])

        if section == "secret-agent" or value.startswith("secrets:"):
            tls = (files["tls-certfile"], files["tls-keyfile"]) if name == "sa-ca-file" else None
            port = fake_agent(self, agent_response(SAMPLE_PASSWORD), requests, tls=tls)

            if name == "sa-port":
                line = line.replace(value, port)
            else:
                agent = "sa-port = {}\n".format(port)

        if section == "secret-agent":
            content = '[cluster]\nuser = "admin"\npassword = "secrets:aql:pw"\n[secret-agent]\n{}\n{}'.format(line, agent)
        else:
            content = "[{}]\n{}\n{}".format(section, line, cluster) + (agent and "[secret-agent]\n" + agent)

        args = ["--only-config-file", self.config(content)] + (["--instance", instance] if instance else [])
        env = dict(os.environ, HOME=self.home, ASPWD=SAMPLE_PASSWORD, ASPWD_B64=b64(SAMPLE_PASSWORD),
                   LDAP_PASSWORD=SAMPLE_PASSWORD, PEMPWD=SAMPLE_PASSWORD, PEMPWD_B64=b64(SAMPLE_PASSWORD))
        out = utils.output(utils.run_aql(args + target, timeout=30, env=env))
        asked = section == "secret-agent" or value.startswith("secrets:")
        works = CONNECT_FAILED in out and "deprecated" not in out and "ignored because" not in out
        connected = "host(s): localhost 1 " in out or name != "host"
        return None if works and connected and len(requests) == asked else content + out

    def test_every_sample_setting_works(self):
        """aql starts with any one line of astools.conf.sample uncommented, and uses its value (TOOLS-4839). The
        paths in the sample aren't tried, only that aql reads a file named there. Not tried: asadm's sections, which
        aql doesn't read, and [include], which has a test of its own."""
        settings = [s for s in self.sample_settings() if not s[0].startswith("asadm") and s[0] != "include"]
        self.assertGreater(len(settings), 50)
        errors = [error for s in settings if (error := self.sample_setting_error(*s))]

        self.assertEqual(errors, [], "\n".join(errors))

    @parameterized.expand(
        [
            ("cluster", 'password = "env:ASPWD"', "env:ASPWD_UNSET"),
            ("cluster", 'password = "env-b64:ASPWD_B64"', "env-b64:ASPWD_B64_UNSET"),
            ("cluster", 'password = "b64:c2VjcmV0"', "b64:@@@"),
            ("cluster", 'tls-keyfile-password = "env:PEMPWD"', "env:PEMPWD_UNSET"),
            ("cluster", 'tls-keyfile-password = "b64:cGFzc3dvcmQ="', "b64:d3Jvbmc="),
            ("cluster", 'host = "localhost:cluster_a:3000"', "127.0.0.1:cluster_a:3000"),
            ("cluster", 'tls-cipher-suite = "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384"', "NOPE"),
            ("cluster_ldap", 'password = "env:LDAP_PASSWORD"', "env:LDAP_PASSWORD_UNSET"),
            ("secret-agent", 'sa-address = "127.0.0.1"', "127.0.0.2"),
        ]
    )
    def test_wrong_sample_setting_is_caught(self, section, line, wrong):
        """The test above fails when a value in the sample is wrong, so aql does read it."""
        settings = [s for s in self.sample_settings() if s[0] == section and s[2].startswith(line)]
        self.assertEqual(len(settings), 1)
        name, line = settings[0][1:]

        self.assertIsNone(self.sample_setting_error(section, name, line))
        self.assertIsNotNone(self.sample_setting_error(section, name, line.replace(line.split('"')[1], wrong)))

    def test_sample_include_example(self):
        """The [include] section names other files, not astools.conf itself, which would include itself. aql reads
        both, and stops without either, as the sample says (TOOLS-4839)."""
        lines = [(name, line) for section, name, line in self.sample_settings() if section == "include"]
        self.assertEqual([name for name, _ in lines], ["file", "directory"])

        for name, line in lines:
            sample_path = line.split('"')[1]
            self.assertNotEqual(os.path.basename(sample_path), "astools.conf")
            there = self.config("") if name == "file" else self.include_directory({"a.conf": ""})

            for path, reads in ((there, True), (self.path("missing"), False)):
                config = self.config("[include]\n" + line.replace(sample_path, path) + "\n")
                out = self.run_aql(["--only-config-file", config])[1]
                self.assertEqual(CONNECT_FAILED in out, reads, out)

    def test_sample_ldap_example_works(self):
        """The [cluster_ldap] example works as a whole, but for its CA file, which the user has (TOOLS-4839)."""
        lines = [line for section, name, line in self.sample_settings()
                 if section == "cluster_ldap" and name != "tls-cafile"]
        config = self.config("[cluster_ldap]\n" + "\n".join(lines) + "\n")
        args = ["--only-config-file", config, "--instance", "ldap"]

        with mock.patch.dict(os.environ, LDAP_PASSWORD="pw"):
            self.assertIn(CONNECT_FAILED, self.run_aql(args)[1])

        # The password comes from the variable: aql names it when it isn't set.
        with mock.patch.dict(os.environ):
            os.environ.pop("LDAP_PASSWORD", None)
            self.assertIn("environment variable LDAP_PASSWORD is not set or empty", self.run_aql(args)[1])

        # The auth mode comes from the example: without TLS, EXTERNAL is refused.
        with open(config) as f:
            no_tls = self.config(f.read().replace("tls-enable = true", "tls-enable = false"))

        with mock.patch.dict(os.environ, LDAP_PASSWORD="pw"):
            out = self.run_aql(["--only-config-file", no_tls, "--instance", "ldap"])[1]

        self.assertIn("TLS is required for external or PKI authentication", out)

    @parameterized.expand([("basic", '"""'), ("literal", "\'\'\'")])
    def test_multiline_password_with_line_ending_backslash(self, _, quotes):
        """A multi-line string drops a backslash at a line's end and the whitespace after it. The parser's
        buffers are wiped now, and grown without realloc() (TOOLS-4794); the value read is the same. The key is
        long and the file over 1000 bytes, so both buffers grow."""
        key = "k" * 150
        port, requests = self.answering_agent()
        config = self.config(
            "# {}\n[secret-agent]\nsa-port = {}\n[cluster]\nuser = \"admin\"\n"
            "password = {q}secrets:aql:\\\n    {}{q}\n".format("x" * 5000, port, key, q=quotes)
        )
        self.run_aql(["--only-config-file", config])

        self.assertEqual(len(requests), 1, requests)
        body = json.loads(requests[0][8:])
        self.assertEqual((body["Resource"], body["SecretKey"]), ("aql", key))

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

    def home_with_default_file(self, content: str) -> str:
        """A HOME whose ~/.aerospike/astools.conf, a default config file, holds content."""
        home = tempfile.mkdtemp(dir=self.dir)
        os.mkdir(os.path.join(home, ".aerospike"))
        write(os.path.join(home, ".aerospike", "astools.conf"), content)
        return home

    def test_missing_include_file_in_a_default_file_stops(self):
        """An [include] file must load wherever the [include] is, a default config file too (TOOLS-4794)."""
        missing = self.path("missing.conf")
        home = self.home_with_default_file('[include]\nfile = "{}"\n'.format(missing))
        rc, out = self.run_aql([], home=home)

        self.assertEqual(rc, 255, out)
        self.assertIn("Error: cannot read config file {}: No such file or directory\n".format(missing), out)
        self.assertNotIn(CONNECT_FAILED, out)

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_include_file_in_a_default_file_stops(self):
        path = self.path("included.conf")
        write(path, "[aql]\ntimeout = 5\n", mode=0o000)
        home = self.home_with_default_file('[include]\nfile = "{}"\n'.format(path))
        rc, out = self.run_aql([], home=home)

        self.assertEqual(rc, 255, out)
        self.assertIn("Error: cannot read config file {}: Permission denied\n".format(path), out)
        self.assertNotIn(CONNECT_FAILED, out)

    @unittest.skipIf(os.geteuid() == 0, "root can read any directory")
    def test_unreadable_include_directory_stops(self):
        """The directory an [include] names must be opened, unlike a directory found in it (TOOLS-4794)."""
        directory = self.include_directory({"a.conf": "[aql]\ntimeout = 5\n"})
        os.chmod(directory, 0o000)
        self.addCleanup(os.chmod, directory, 0o755)
        config = self.config('[include]\ndirectory = "{}"\n'.format(directory))
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertEqual(rc, 255, out)
        self.assertIn("Failed to open directory {}: Permission denied\n".format(directory), out)
        self.assertNotIn(CONNECT_FAILED, out)

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_file_in_an_include_directory_is_skipped(self):
        """aql goes on without it, to connect (TOOLS-4794)."""
        directory = self.include_directory({})
        path = os.path.join(directory, "a.conf")
        write(path, "[aql]\ntimeout = 5\n", mode=0o000)
        config = self.config('[include]\ndirectory = "{}"\n'.format(directory))
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertIn("Skipped config file {}: Permission denied\n".format(path), out)
        self.assertIn(CONNECT_FAILED, out)

    def test_help_says_which_config_files_must_load(self):
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn(
            "A file that --config-file, --only-config-file or [include] file names must be\n"
            "read and parsed, and a directory that [include] directory names must be\n"
            "opened, or aql stops. That holds wherever the [include] is, in a default\n"
            "configuration file too. Any other file that can be read, a default\n"
            "configuration file or a file in an include directory or in a directory in\n"
            "it, must load whole too: a parse error, a value aql refuses or a key it\n"
            "doesn't know stops aql. A default configuration file that isn't there is\n"
            "passed over. One that can't be read is skipped, as is a file in an include\n"
            "directory that can't be read or isn't a regular file, and a directory in it\n"
            "that can't be opened.",
            out,
        )

    # A default config file that can't be read (TOOLS-4794).

    def unreadable_home(self) -> tuple[str, str]:
        home = self.home_with_default_file('[cluster]\ntls-enable = true\n')
        path = os.path.join(home, ".aerospike", "astools.conf")
        os.chmod(path, 0o000)
        return home, path

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_default_file_is_a_skip(self):
        """It was a warning, and aql went on as if nothing was missing."""
        home, path = self.unreadable_home()
        rc, out = self.run_aql([], home=home)

        self.assertIn("Skipped config file {}: Permission denied\n".format(path), out)
        self.assertNotIn("Warning: cannot read config file", out)
        self.assertIn(CONNECT_FAILED, out)

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_default_file_refuses_secrets(self):
        """It may have held the agent's TLS settings, so no request is made, to an agent at a closed port either."""
        home, path = self.unreadable_home()
        rc, out = self.run_aql(SECRET_PASSWORD + ["--sa-address", "127.0.0.1", "--sa-port", str(closed_port())],
                               home=home)

        self.assertNotEqual(rc, 0)
        self.assertIn(not_asking(path), out)
        self.assertNotIn("secret agent request", out)
        self.assertNotIn(CONNECT_FAILED, out)

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_unreadable_default_file_stops_with_fail_on_skipped(self):
        home, path = self.unreadable_home()
        rc, out = self.run_aql(["--fail-on-skipped"], home=home)

        self.assertIn("Skipped config file {}: Permission denied\n".format(path), out)
        self.assertEqual(rc, 255, out)
        self.assertIn("Error: a config file was skipped, and fail-on-skipped is set\n", out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_missing_default_file_is_not_a_skip(self):
        home = tempfile.mkdtemp(dir=self.dir)
        rc, out = self.run_aql(["--fail-on-skipped"] + SECRET_PASSWORD
                               + ["--sa-address", "127.0.0.1", "--sa-port", str(closed_port())], home=home)

        self.assertNotIn("Skipped config file", out)
        self.assertNotIn("not asking", out)
        self.assertIn("secret agent request", out)

    # --fail-on-skipped (TOOLS-4794).

    SKIP_HALTED = "Error: a config file was skipped, and fail-on-skipped is set\n"

    def directory_with_a_skipped_file(self) -> tuple[str, str]:
        """An include directory with a link to a file that isn't there, which is skipped, as root too. A file that
        can be read and has an error stops aql."""
        directory = self.include_directory({})
        path = os.path.join(directory, "tls.conf")
        os.symlink(self.path("missing.conf"), path)
        return directory, path

    SKIPPED_MISSING = "Skipped config file {}: No such file or directory\n"

    def assert_halted(self, rc: int, out: str, requests: list | None = None):
        self.assertEqual(rc, 255, out)
        self.assertIn(self.SKIP_HALTED, out)
        self.assertNotIn(CONNECT_FAILED, out)
        self.assertNotIn("not asking the secret agent", out)

        if requests is not None:
            self.assertEqual(requests, [])

    @unittest.skipIf(os.geteuid() == 0, "root can read any file")
    def test_fail_on_skipped_stops_on_an_unreadable_file(self):
        """Before the Secret Agent is asked, and before aql connects."""
        directory = self.include_directory({})
        path = os.path.join(directory, "tls.conf")
        write(path, "[cluster]\ntls-enable = true\n", mode=0o000)
        rc, out, requests = self.run_with_include_directory(directory, SECRET_PASSWORD + ["--fail-on-skipped"])

        self.assertIn("Skipped config file {}: Permission denied\n".format(path), out)
        self.assert_halted(rc, out, requests)

    def test_fail_on_skipped_stops_before_the_secret_agent(self):
        directory, path = self.directory_with_a_skipped_file()
        rc, out, requests = self.run_with_include_directory(directory, SECRET_PASSWORD + ["--fail-on-skipped"])

        self.assertIn(self.SKIPPED_MISSING.format(path), out)
        self.assert_halted(rc, out, requests)

    def test_fail_on_skipped_stops_on_a_file_that_is_not_regular(self):
        directory = self.include_directory({})
        os.mkfifo(os.path.join(directory, "tls.conf"))
        config = self.config('[include]\ndirectory = "{}"\n'.format(directory))
        rc, out = self.run_aql(["--only-config-file", config, "--fail-on-skipped"])

        self.assertIn("not a regular file", out)
        self.assert_halted(rc, out)

    def test_fail_on_skipped_in_a_default_file(self):
        directory, _ = self.directory_with_a_skipped_file()
        home = self.home_with_default_file(
            '[aql]\nfail-on-skipped = true\n[include]\ndirectory = "{}"\n'.format(directory))
        rc, out = self.run_aql([], home=home)

        self.assert_halted(rc, out)

    @parameterized.expand(
        [
            ("unset", ""),
            ("false", "[aql]\nfail-on-skipped = false\n"),
        ]
    )
    def test_without_fail_on_skipped_a_skip_goes_on(self, _, aql_section):
        directory, path = self.directory_with_a_skipped_file()
        config = self.config('{}[include]\ndirectory = "{}"\n'.format(aql_section, directory))
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertIn(self.SKIPPED_MISSING.format(path), out)
        self.assertNotIn(self.SKIP_HALTED, out)
        self.assertIn(CONNECT_FAILED, out)

    def test_last_file_read_sets_fail_on_skipped(self):
        """~/.aerospike/astools.conf, read after /etc/aerospike/astools.conf, can turn it off, as -C can here."""
        directory, _ = self.directory_with_a_skipped_file()
        home = self.home_with_default_file(
            '[aql]\nfail-on-skipped = true\n[include]\ndirectory = "{}"\n'.format(directory))
        config = self.config("[aql]\nfail-on-skipped = false\n")
        rc, out = self.run_aql(["--config-file", config], home=home)

        self.assertNotIn(self.SKIP_HALTED, out)
        self.assertIn(CONNECT_FAILED, out)

    def test_fail_on_skipped_without_a_skip_changes_nothing(self):
        directory = self.include_directory({"a.conf": "[aql]\ntimeout = 5\n"})
        config = self.config('[aql]\nfail-on-skipped = true\n[include]\ndirectory = "{}"\n'.format(directory))
        rc, out = self.run_aql(["--only-config-file", config, "--fail-on-skipped"])

        self.assertNotIn(self.SKIP_HALTED, out)
        self.assertNotIn("Skipped config file", out)
        self.assertIn(CONNECT_FAILED, out)

    def test_fail_on_skipped_with_no_config_file(self):
        rc, out = self.run_aql(["-N", "--fail-on-skipped"])

        self.assertNotIn(self.SKIP_HALTED, out)
        self.assertIn(CONNECT_FAILED, out)

    def test_fail_on_skipped_in_an_instance_section(self):
        """[aql_x] replaces [aql] under --instance x, so its key is the one read."""
        directory, _ = self.directory_with_a_skipped_file()
        config = self.config(
            '[aql]\nfail-on-skipped = false\n[aql_x]\nfail-on-skipped = true\n'
            '[include]\ndirectory = "{}"\n'.format(directory))

        rc, out = self.run_aql(["--only-config-file", config, "--instance", "x"])
        self.assert_halted(rc, out)

        rc, out = self.run_aql(["--only-config-file", config])
        self.assertIn("Skipped config file", out)
        self.assertNotIn(self.SKIP_HALTED, out)
        self.assertIn(CONNECT_FAILED, out)

    def test_fail_on_skipped_must_be_a_boolean(self):
        config = self.config('[aql]\nfail-on-skipped = "yes"\n')
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertEqual(rc, 255, out)
        self.assertIn("Invalid parameter value for `fail-on-skipped` in `aql` section", out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_sample_offers_fail_on_skipped(self):
        with open(utils.absolute_path("..", "pkg", "astools.conf.sample")) as f:
            sample = f.read()

        aql = sample[sample.index("\n[aql]\n"):sample.index("\n[aql_secure]\n")]
        line = next(line for line in aql.splitlines() if line.startswith("# fail-on-skipped = "))
        rc, out = self.run_aql(["--only-config-file", self.config("[aql]\n" + line[2:] + "\n")])

        self.assertIn(CONNECT_FAILED, out)
        self.assertNotIn("Unknown parameter", out)

    def test_help_says_what_a_skip_loses(self):
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn(
            "that can't be opened. After a skip, 'secrets:' passwords are refused: the file\n"
            "may have held the [secret-agent] section. aql goes on without a skipped file's\n"
            "settings: TLS settings in it are lost, and aql connects without TLS. Name a\n"
            "file that must load with [include] file, or set fail-on-skipped. An include\n"
            "directory's files are read in the order of their paths, sorted byte by byte:\n"
            "where two set the same key, the one whose path sorts last wins.\n"
            "Files an editor or a package manager leaves there are passed over: vim's swap\n"
            "files (.NAME.swp), emacs' .#NAME and #NAME#, and names that end with '~',\n"
            ".rpmsave, .rpmnew, .rpmorig, .dpkg-old, .dpkg-new or .dpkg-dist.\n",
            out,
        )
        self.assertIn(
            " --fail-on-skipped    Stop, before a password is read or aql connects, when a\n"
            "                      config file was skipped: a default file, or one in an\n"
            "                      include directory, that couldn't be read, or one in an\n"
            "                      include directory that wasn't a regular file. Takes no\n"
            "                      value. In a config file: fail-on-skipped = true, in\n"
            "                      [aql]. Default: false\n",
            out,
        )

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

    @parameterized.expand(
        [
            ("syntax_error", "agent.conf", '[secret-agent]\nsa-ca-file = "/x.pem"\n[no\n', "line 3: "),
            ("unclosed_quote", "tls.conf", '[cluster]\ntls-enable = true\ntls-name = "db.prod\n',
             "line 3: unterminated quote"),
            ("nul_byte", "tls.conf", "[cluster]\ntls-enable = true\n\0", "file contains a NUL byte"),
            ("in_a_subdirectory", os.path.join("sub", "tls.conf"), "[cluster]\n[no\n", "line 2: "),
            ("bad_value", "tls.conf", "[cluster]\ntls-enable = yes\n",
             "Invalid parameter value for `tls-enable` in `cluster` section"),
            ("unquoted_string", "tls.conf", "[cluster]\ntls-enable = true\ntls-name = db.prod\n",
             "Invalid parameter value for `tls-name` in `cluster` section"),
            ("wrong_type", "tls.conf", "[cluster]\npassword = 5\n",
             "Invalid parameter value for `password` in `cluster` section"),
            ("out_of_range", "tls.conf", "[cluster]\nport = 70000\n", "expected an integer from 1 to 65535"),
            ("unknown_key", "tls.conf", "[cluster]\nunknown-key = 1\n",
             "Unknown parameter `unknown-key` in `cluster` section"),
            ("bad_agent_section", "agent.conf", "[secret-agent]\nsa-port = 0\n", "sa-port"),
        ]
    )
    def test_file_with_an_error_stops(self, _, name, content, error):
        """It was skipped, and aql went on without what it held, such as the TLS settings: a literal password went
        out without TLS. A file in an include directory that can be read must now load whole, as a named file
        must, or aql stops (TOOLS-4794)."""
        directory = self.include_directory({})
        path = os.path.join(directory, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        write(path, content)
        rc, out, requests = self.run_with_include_directory(directory, ["-U", "admin", "-P", "literal"])

        self.assertEqual(rc, 255, out)
        self.assertIn(error, out)
        self.assertIn("in file [1:{}]\n".format(path), out)
        self.assertNotIn("Skipped config file", out)
        self.assertNotIn(CONNECT_FAILED, out)
        self.assertEqual(requests, [])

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

    def test_file_whose_include_is_not_reached_stops(self):
        """The included file may hold the agent's settings, and an error before [include] leaves it unread. The
        file was skipped, and secrets refused; it now stops aql (TOOLS-4794)."""
        included = self.config('[secret-agent]\nsa-ca-file = "/x.pem"\n')
        directory = self.include_directory(
            {"agent.conf": '[cluster]\nunknown-key = 1\n[include]\nfile = "{}"\n'.format(included)}
        )
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertEqual(rc, 255, out)
        self.assertEqual(requests, [])
        self.assertNotIn("Skipped config file", out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_shared_file_with_a_key_aql_does_not_know_stops(self):
        """A shared astools.conf with a key aql doesn't know, such as asbackup's, was skipped, and aql went on to
        ask its agent. It now stops aql, as the key does in a default or named file (TOOLS-4794)."""
        directory = self.include_directory({"shared.conf": "[cluster]\nuse-services-alternate = true\n"})
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertEqual(rc, 255, out)
        self.assertIn("Unknown parameter `use-services-alternate` in `cluster` section", out)
        self.assertEqual(requests, [])
        self.assertNotIn(CONNECT_FAILED, out)

    @parameterized.expand(
        [
            ("b64", ["-P", "b64:" + base64.b64encode(b"s3cret").decode()]),
            ("env", ["-P", "env:AQL_TEST_SHORT_PW"]),
            ("literal", ["-P", "s3cret"]),
        ]
    )
    def test_other_password_forms_work_after_a_skipped_file(self, _, args):
        directory = self.include_directory({})
        os.symlink(self.path("missing.conf"), os.path.join(directory, "agent.conf"))

        with mock.patch.dict(os.environ, {"AQL_TEST_SHORT_PW": "s3cret"}):
            rc, out, requests = self.run_with_include_directory(directory, ["-U", "admin"] + args)

        self.assertNotIn("not asking", out)
        self.assertEqual(requests, [])
        self.assertIn(CONNECT_FAILED, out)

    # HOME.

    @parameterized.expand([("file", "file", "missing.conf"), ("directory", "directory", "missing.d")])
    def test_missing_include_inside_an_include_directory_stops(self, _, key, name):
        """An [include] that can't be read stops aql, also in a file inside an include directory, which skipped the
        file and went on to connect (TOOLS-4794)."""
        missing = self.path(name)
        directory = self.include_directory({"inner.conf": '[include]\n{} = "{}"\n'.format(key, missing)})
        rc, out = self.run_aql(["--only-config-file", self.config('[include]\ndirectory = "{}"\n'.format(directory)),
                                "-U", "admin", "-P", "literal"])

        self.assertNotEqual(rc, 0, out)
        self.assertIn(missing, out)
        self.assertNotIn("not asking", out)
        self.assertNotIn(CONNECT_FAILED, out)

    @unittest.skipIf(os.geteuid() == 0, "root can read any directory")
    def test_unreadable_subdirectory_is_skipped(self):
        """A directory found in an include directory, such as a root-only lost+found, is skipped, not fatal."""
        directory = self.include_directory({})
        sub = os.path.join(directory, "lost+found")
        os.mkdir(sub, 0o000)
        self.addCleanup(os.chmod, sub, 0o755)
        rc, out = self.run_aql(["--only-config-file", self.config('[include]\ndirectory = "{}"\n'.format(directory))])

        self.assertIn("Skipped config file {}".format(sub), out)
        self.assertIn(CONNECT_FAILED, out)

    def test_fifo_in_an_include_directory_refuses_secrets(self):
        """A FIFO wasn't read and wasn't recorded, so secrets were fetched though it may have held agent settings
        (TOOLS-4794)."""
        directory = self.include_directory({})
        path = os.path.join(directory, "agent.conf")
        os.mkfifo(path)
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertIn("Skipped config file {}: not a regular file\n".format(path), out)
        self.assert_refused(path, rc, out, requests)

    def test_socket_in_an_include_directory_refuses_secrets(self):
        # A short directory: a socket path has a length limit.
        directory = tempfile.mkdtemp(prefix="aql")
        self.addCleanup(shutil.rmtree, directory)
        path = os.path.join(directory, "s.conf")
        server = socket.socket(socket.AF_UNIX)
        server.bind(path)
        self.addCleanup(server.close)
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertIn("Skipped config file {}: not a regular file\n".format(path), out)
        self.assert_refused(path, rc, out, requests)

    def test_link_to_dev_null_is_not_a_skip(self):
        """Kubernetes turns a file off with a link to /dev/null."""
        directory = self.include_directory({})
        os.symlink("/dev/null", os.path.join(directory, "off.conf"))
        rc, out, requests = self.run_with_include_directory(directory)

        self.assertNotIn("Skipped", out)
        self.assertEqual(len(requests), 1, out)

    def test_directory_that_includes_itself_is_read_once(self):
        """Each file included the directory again, so N files were read N + N^2 + N^3 + N^4 times (TOOLS-4794)."""
        directory = tempfile.mkdtemp(dir=self.dir)

        for i in range(16):
            write(os.path.join(directory, "{}.conf".format(i)), '[include]\ndirectory = "{}"\n'.format(directory))

        start = time.time()
        rc, out = self.run_aql(["--only-config-file", self.config('[include]\ndirectory = "{}"\n'.format(directory))])

        self.assertLess(time.time() - start, 20)
        self.assertNotIn("Skipped", out)
        self.assertIn(CONNECT_FAILED, out)

    def test_too_many_config_files_stop(self):
        """Includes multiply the files read, so a run stops past 1000 (TOOLS-4794)."""
        directory = tempfile.mkdtemp(dir=self.dir)

        for i in range(1001):
            write(os.path.join(directory, "{}.conf".format(i)), "")

        rc, out = self.run_aql(["--only-config-file", self.config('[include]\ndirectory = "{}"\n'.format(directory))])

        self.assertNotEqual(rc, 0)
        self.assertIn("Error: more than 1000 config files, through includes\n", out)
        self.assertNotIn(CONNECT_FAILED, out)

    def connect_output(self, directory: str) -> str:
        """aql's output when it connects with the host and port the config files alone set."""
        config = self.config('[cluster]\nhost = "127.0.0.1"\n[include]\ndirectory = "{}"\n'.format(directory))
        out = utils.run_aql(["--only-config-file", config, "-c", "show namespaces"], timeout=30,
                            env=dict(os.environ, HOME=self.home))
        return utils.output(out)

    @staticmethod
    def two_closed_ports() -> tuple[int, int]:
        first = closed_port()
        second = closed_port()

        while second == first:
            second = closed_port()

        return first, second

    def test_files_in_an_include_directory_are_read_in_sorted_order(self):
        """The last file to set a key wins, so the order matters. aql read them in readdir() order, the file
        system's: on APFS, 90-local.conf came before 10-defaults.conf, so the defaults won. They're read sorted
        now, as asadm reads them (TOOLS-4794). 20 files, so readdir() order is unlikely to be sorted."""
        other, last = self.two_closed_ports()
        files = {"{:02}-site.conf".format(i): "[cluster]\nport = {}\n".format(other) for i in range(19)}
        files["90-local.conf"] = "[cluster]\nport = {}\n".format(last)
        out = self.connect_output(self.include_directory(files))

        self.assertIn("127.0.0.1:{}".format(last), out)
        self.assertNotIn("127.0.0.1:{}".format(other), out)

    def test_a_file_sorts_before_a_directory_its_name_extends(self):
        """Sorted by path, as asadm sorts them: a.conf before a/x.conf, as "." sorts before "/". Sorting names
        alone would put the directory a first (TOOLS-4794)."""
        first, last = self.two_closed_ports()
        directory = self.include_directory({"a.conf": "[cluster]\nport = {}\n".format(first)})
        os.mkdir(os.path.join(directory, "a"))
        write(os.path.join(directory, "a", "x.conf"), "[cluster]\nport = {}\n".format(last))
        out = self.connect_output(directory)

        self.assertIn("127.0.0.1:{}".format(last), out)
        self.assertNotIn("127.0.0.1:{}".format(first), out)

    @parameterized.expand([(name,) for name in [
        "tls.conf~", "tls.conf.rpmsave", "tls.conf.rpmnew", "tls.conf.rpmorig", "tls.conf.dpkg-old",
        "tls.conf.dpkg-new", "tls.conf.dpkg-dist", ".tls.conf.swo", ".#tls.conf", "#tls.conf#",
    ]])
    def test_leftover_copy_is_not_read(self, name):
        """A backup or a package's copy of a file sorts after it, so its old settings won (TOOLS-4794)."""
        current, old = self.two_closed_ports()
        directory = self.include_directory({
            "tls.conf": "[cluster]\nport = {}\n".format(current),
            name: "[cluster]\nport = {}\n".format(old),
        })
        out = self.connect_output(directory)

        self.assertIn("127.0.0.1:{}".format(current), out)
        self.assertNotIn("Skipped", out)

    def test_hidden_file_is_read(self):
        """Only an editor's or a package's leftovers are passed over: a hidden file a user named is read, as is
        Kubernetes' "..data" (TOOLS-4794)."""
        hidden = closed_port()
        directory = self.include_directory({
            "a.conf": "[aql]\ntimeout = 5000\n",
            ".mysecret.conf": "[cluster]\nport = {}\n".format(hidden),
        })
        out = self.connect_output(directory)

        self.assertIn("127.0.0.1:{}".format(hidden), out)

    def test_vim_swap_file_is_not_read(self):
        """Vim's swap file has the edited file's mode and NUL bytes, so while the file was open, aql stopped with a
        parse error, or, for a user who couldn't read it, skipped it (TOOLS-4794)."""
        directory = self.include_directory({"tls.conf": "[cluster]\nport = 3000\n"})
        swap = os.path.join(directory, ".tls.conf.swp")

        with open(swap, "wb") as f:
            f.write(b"b0VIM 9.1\0\0\0\0" + b"\0" * 100)

        rc, out, requests = self.run_with_include_directory(directory)

        self.assertNotIn("NUL byte", out)
        self.assertNotIn("Skipped", out)
        self.assertEqual(len(requests), 1, out)

    def test_value_of_the_wrong_type_in_an_include_directory_stops(self):
        """config_str() cleared the password before it read the new value, so `password = 5` left it NULL, the file
        was skipped, and aql crashed in strcmp(). The file now stops aql, and the old value is kept until then
        (TOOLS-4794)."""
        directory = self.include_directory({"bad.conf": "[cluster]\npassword = 5\n"})
        config = self.config('[cluster]\nuser = "u"\n[include]\ndirectory = "{}"\n'.format(directory))
        out = utils.run_aql(["--only-config-file", config] + UNREACHABLE, piped="pw\n", timeout=30,
                            env=dict(os.environ, HOME=self.home))
        text = utils.output(out)

        self.assertEqual(out.returncode, 255, text)
        self.assertIn("Invalid parameter value for `password` in `cluster` section", text)
        self.assertNotIn(CONNECT_FAILED, text)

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

    @parameterized.expand([("shallow", 50), ("at_the_limit", 100)])
    def test_shallow_nesting_parses(self, _, depth):
        config = self.config("[aql]\nx = {}{}\n".format("[" * depth, "]" * depth))
        rc, out = self.run_aql(["--only-config-file", config])

        self.assertNotIn("Parse error", out)
        self.assertIn(CONNECT_FAILED, out)

    def test_nesting_past_the_limit_is_a_parse_error(self):
        self.assert_parse_error("[aql]\nx = {}{}\n".format("[" * 101, "]" * 101), "line 2: nested too deep")

    def test_highest_port_is_taken(self):
        self.assert_connects_to_its_host('[cluster]\nhost = "127.0.0.1"\nport = 65535\n', 65535)

    def test_highest_port_is_taken_on_the_command_line(self):
        out = utils.run_aql(["--no-config-file", "-h", "127.0.0.1", "-p", "65535", "-c", "show namespaces"], timeout=30)
        text = out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

        self.assertNotIn("invalid value", text)
        self.assertIn(CONNECT_FAILED, text)

    # A file read whole, and nothing past a NUL (TOOLS-4794).

    @parameterized.expand(
        [
            ("port", '[cluster]\nhost="a"\n\0[aql]\nport=70000\n[bad\n'),
            ("secret_agent", '[cluster]\nhost="a"\n\0[secret-agent]\nsa-port = 1\n'),
            ("include", '[cluster]\nhost="a"\n\0[include]\nfile = "/x"\n'),
        ]
    )
    def test_nul_byte_is_refused(self, _, content):
        """The parser stopped at the NUL, so the sections after it were passed over without an error."""
        self.assert_parse_error(content, "file contains a NUL byte")

    def test_endless_file_is_refused(self):
        """A file was read to its end, so /dev/zero or an endless pipe ran aql out of memory."""
        fifo = self.path("endless.conf")
        os.mkfifo(fifo)
        stop = threading.Event()

        def stream():
            try:
                with open(fifo, "w") as f:
                    while not stop.is_set():
                        f.write("# " + "x" * 1000 + "\n")
            except (BrokenPipeError, OSError):
                pass

        thread = threading.Thread(target=stream, daemon=True)
        thread.start()
        self.addCleanup(stop.set)

        start = time.time()
        rc, out = self.run_aql(["--only-config-file", fifo], timeout=30)

        self.assertLess(time.time() - start, 30)
        self.assertNotEqual(rc, 0)
        self.assertIn("file too large: 4194304 bytes or more", out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_small_fifo_is_read(self):
        """A config file can be a pipe, as --config-file <(gen) is."""
        fifo = self.path("small.conf")
        os.mkfifo(fifo)

        def stream():
            with open(fifo, "w") as f:
                f.write('[cluster]\nhost = "127.0.0.1"\nport = 1\n')

        threading.Thread(target=stream, daemon=True).start()
        rc, out = self.run_aql(["--only-config-file", fifo], timeout=30)

        self.assertNotIn("Parse error", out)
        self.assertIn(CONNECT_FAILED, out)

    @parameterized.expand(
        [
            ("cluster", "cluster", "password", '"x"'),
            ("aql", "aql", "outputmode", '"table"'),
            ("secret_agent", "secret-agent", "sa-address", '"127.0.0.1"'),
            ("include", "include", "directory", None),
        ]
    )
    def test_every_spelling_of_a_key_is_read(self, _, section, key, value):
        """Keys match in any case, so 256 spellings of a key are one key to aql but 256 to TOML. The loop over each
        section's keys counted in 8 bits, and went back to the first key forever. Only the first 8 letters change
        case: a repeated spelling, as of a '-', is a duplicate key to TOML."""
        if value is None:
            value = '"{}"'.format(tempfile.mkdtemp(dir=self.dir))

        letters = [i for i, c in enumerate(key) if c.isalpha()][:8]
        lines = ["[{}]".format(section)]

        for upper in itertools.product([False, True], repeat=8):
            spelled = list(key)

            for i, u in zip(letters, upper):
                spelled[i] = spelled[i].upper() if u else spelled[i]

            lines.append("{} = {}".format("".join(spelled), value))

        config = self.config("\n".join(lines) + "\n")
        rc, out = self.run_aql(["--only-config-file", config], timeout=10)

        self.assertNotIn("Parse error", out)
        self.assertIn(CONNECT_FAILED, out)

    def assert_connects_to_its_host(self, content: str, port: int = 1):
        """The file parses, and aql tries the host and port its [cluster] section names: 127.0.0.1 and the port."""
        config = self.config(content)
        out = utils.run_aql(["--only-config-file", config, "-c", "show namespaces"], timeout=30,
                            env=dict(os.environ, HOME=self.home))
        text = out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")

        self.assertNotIn("Parse error", text)
        self.assertIn("Socket connect failed: 127.0.0.1:{}".format(port), text)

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
            # TOOLS-4761: a number beyond its option's range once wrapped around. TOOLS-4794: the error gives the
            # range, as the command line does.
            ("cluster_port_beyond_an_int", "[cluster]\nport = 4294967297\n",
             "Invalid parameter value for `port` in `cluster` section: expected an integer from 1 to 65535."),
            ("cluster_port_beyond_a_port", "[cluster]\nport = 65537\n",
             "Invalid parameter value for `port` in `cluster` section: expected an integer from 1 to 65535."),
            ("cluster_port_just_beyond_a_port", "[cluster]\nport = 65536\n",
             "Invalid parameter value for `port` in `cluster` section: expected an integer from 1 to 65535."),
            ("cluster_port_zero", "[cluster]\nport = 0\n",
             "Invalid parameter value for `port` in `cluster` section: expected an integer from 1 to 65535."),
            ("aql_timeout_beyond_an_int", "[aql]\ntimeout = 2147483648\n",
             "Invalid parameter value for `timeout` in `aql` section: expected an integer from 0 to 2147483647."),
            # TOOLS-4794: the C client keeps a timeout in a uint32, so -1 would be a 49-day deadline.
            ("aql_timeout_negative", "[aql]\ntimeout = -1\n",
             "Invalid parameter value for `timeout` in `aql` section: expected an integer from 0 to 2147483647."),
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
            ("timeout_text", ["-T", "slow"], "--timeout", "slow", "0 to 2147483647"),
            ("timeout_beyond_an_int", ["--timeout", "2147483648"], "--timeout", "2147483648", "0 to 2147483647"),
            # TOOLS-4794: the C client keeps a timeout in a uint32, so -1 would be a 49-day deadline.
            ("timeout_negative_short", ["-T", "-1"], "--timeout", "-1", "0 to 2147483647"),
            ("timeout_negative_long", ["--timeout", "-1"], "--timeout", "-1", "0 to 2147483647"),
            ("port_just_beyond_a_port", ["--port", "65536"], "--port", "65536", "1 to 65535"),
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

    @parameterized.expand([("short", "-C"), ("long", "--config-file")])
    def test_no_config_file_with_a_config_file_is_refused(self, _, opt):
        """--config-file was ignored (TOOLS-4794)."""
        rc, out = self.run_aql(["-N", opt, self.config("")])

        self.assertNotEqual(rc, 0)
        self.assertIn("mutually exclusive", out)
        self.assertNotIn(CONNECT_FAILED, out)

    def test_help_names_non_string_keys_by_their_text(self):
        """A non-string key isn't named "as the raw mode prints it": a blob key has every byte (TOOLS-4794)."""
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn('text: "7" for the integer 7, and every byte of a blob\n', out)
        self.assertIn("in hex, as BLOB(0001ABFF). A map with two keys of the\n", out)
        self.assertNotIn("as the raw mode prints it", out)
        self.assertIn("These forms don't change with -n.", out)

    def test_help_says_dollar_names_get_a_backslash(self):
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn(
            "                      These forms don't change with -n. A bin name or string map\n"
            "                      key that starts with $ gets a backslash in front, as \\$blob,\n"
            "                      so it can't be taken for them, and one that starts with a\n"
            "                      backslash gets another. A double is the shortest number\n",
            out,
        )

    def test_help_says_doubles_are_shortest(self):
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn(
            "                      backslash gets another. A double is the shortest number\n"
            "                      that reads back as the same double, as 0.1, and a vector's\n"
            "                      float the shortest that reads back as the same float.\n",
            out,
        )

    def test_help_says_a_bin_named_pk_is_escaped(self):
        out = utils.run_aql(["--options"]).stdout.decode()

        self.assertIn(
            "                      In every mode, a bin named PK is shown as \\PK, apart from\n"
            "                      the record's key, PK, and a bin name that starts with a\n"
            "                      backslash gets another.\n",
            out,
        )
