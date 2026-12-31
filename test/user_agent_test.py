# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

"""The user agent aql sends to the server, "1,aql-<version>,<user>" (TOOLS-4885).

The server lists the user agents of its open connections in the user-agents info command, from 8.1 on.
"""

import base64
import re
import subprocess
import time
import unittest

import aerospike
from parameterized import parameterized

import utils

# The longest user agent the server takes.
MAX_LEN = 63


def aql_version() -> str:
    return re.search(r"^Version (\S+)$", utils.output(utils.run_aql(["--version"])), re.M).group(1)


def user_agents(client) -> list[str]:
    agents = []

    for error, response in client.info_all("user-agents").values():
        assert error is None, error

        for encoded in re.findall(r"user-agent=([^:;]+):", response):
            agents.append(base64.b64decode(encoded).decode())

    return agents


class UserAgentTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        utils.run_containers("user-agent", 1)
        cls.addClassCleanup(utils.shutdown_containers)
        cls.client = aerospike.client({"hosts": [(utils.SERVER_IP, utils.PORT)]}).connect()
        cls.addClassCleanup(cls.client.close)

        build = next(iter(cls.client.info_all("build").values()))[1].split("\t")[-1].strip()

        if tuple(int(n) for n in build.split(".")[:2]) < (8, 1):
            raise unittest.SkipTest("server {} has no user agents".format(build))

    def sent(self, args) -> list[str]:
        """The user agents of aql's that the server lists while an interactive aql is connected."""
        aql = subprocess.Popen(
            [utils.aql_path()] + utils.server_args() + args,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

        try:
            deadline = time.time() + 15

            # The server refreshes its list each second.
            while time.time() < deadline and aql.poll() is None:
                agents = [agent for agent in user_agents(self.client) if ",aql-" in agent]

                if agents:
                    return agents

                time.sleep(0.2)
        finally:
            aql.kill()
            out = aql.communicate()[0].decode(errors="replace")

        self.fail("the server listed no user agent of aql's: {}\n{}".format(user_agents(self.client), out))

    def tearDown(self):
        # So that the next test doesn't find this one's.
        deadline = time.time() + 15

        while any(",aql-" in agent for agent in user_agents(self.client)):
            self.assertLess(time.time(), deadline, "aql's connection is still listed")
            time.sleep(0.2)

    @parameterized.expand(
        [
            ("no_user", [], "unknown"),
            # The server has no security, so it takes any user.
            ("user", ["-U", "alice", "-Psecret"], "alice"),
        ]
    )
    def test_user_agent(self, name, args, user):
        self.assertEqual(self.sent(args), ["1,aql-{},{}".format(aql_version(), user)])

    def test_long_user_is_shortened(self):
        user = "u" * 63
        self.assertEqual(self.sent(["-U", user, "-Psecret"]), ["1,aql-{},{}".format(aql_version(), user)[:MAX_LEN]])
