/*
 * Copyright 2015-2022 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

//==========================================================
// Includes.
//

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <getopt.h>
#include <string.h>
#include <dirent.h>
#include <sys/stat.h>
#include <arpa/inet.h>

#include <aerospike/mod_lua.h>
#include <aerospike/mod_lua_config.h>

#include <asql.h>
#include "asql_conf.h"
#include "asql_print.h"
#include "toml.h"

#include "renderer/json_renderer.h"
#include "renderer/no_renderer.h"
#include "renderer/raw_renderer.h"
#include "renderer/table.h"



//==========================================================
// Typedefs & constants.
//

#define ASQL_CONFIG_FILE ".aerospike/astools.conf"
#define ERR_BUF_SIZE 1024

#define SA_DEFAULT_HOST "127.0.0.1"
#define SA_DEFAULT_PORT "3005"
#define SA_DEFAULT_TIMEOUT_MS 1000

#define SA_ADDRESS_EXPECTED "<host>[:<port>] or [<ipv6>][:<port>]"
#define SA_PORT_EXPECTED "an integer from 1 to 65535"
#define SA_TIMEOUT_EXPECTED "an integer from 1 to 2147483647"
#define SA_CA_FILE_EXPECTED "a path to a CA certificate file"

// How a config file is read, and what happens when it can't be opened.
typedef enum {
	// /etc/aerospike/astools.conf or ~/.aerospike/astools.conf: it needn't exist.
	CONF_DEFAULT,
	// --config-file, --only-config-file or an include file: it must be read.
	CONF_NAMED,
	// A file in an include directory: it's skipped.
	CONF_IN_DIR
} conf_file_kind;

//=========================================================
// Inline and Macros.
//

#define ASQL_SET_OPTION_IS_VAR(entry, var) ((entry).offset == offsetof(struct asql_config, var))
#define PTR(c, offset) (((char* )(c)) + (offset))

#ifndef MAX
#define MAX(a,b) ((a) > (b) ? (a) : (b))
#endif


//=========================================================
// Globals.
//
char* DEFAULTPASSWORD = "SomeRandomDefaultPassword";
asql_set_option* g_asql_set_option_table;

static struct option options[] =
{
	// Non Config file options
	{"version", no_argument, 0, 'V'},
	{"options", no_argument, 0, 'O'},
	{"help", no_argument, 0, 'E'},
	{"command", required_argument, 0, 'c'},
	{"file", required_argument, 0, 'f'},

	{"instance", required_argument, 0, 'I'},
	{"config-file", required_argument, 0, 'C'},
	{"no-config-file", no_argument, 0, 'N'},
	{"only-config-file", required_argument, 0, 'Y'},

	// Config options
	{"echo", no_argument, 0, 'e'},
	{"verbose", no_argument, 0, 'v'},
	{"host", required_argument, 0, 'h'},
	{"tls-name", required_argument, 0, 1014},
	{"services-alternate", no_argument, 0, 'a'},
	{"port", required_argument, 0, 'p'},
	{"user", required_argument, 0, 'U'},
	{"password", optional_argument, 0, 'P'},
	{"auth", required_argument, 0, 'A'},
	{"tls-enable", no_argument, 0, 1000},
	{"tls-encrypt-only", no_argument, 0, 1001},
	{"tls-cafile", required_argument, 0, 1002},
	{"tls-capath", required_argument, 0, 1003},
	{"tls-protocols", required_argument, 0, 1004},
	{"tls-cipher-suite", required_argument, 0, 1005},
	{"tls-crl-check", no_argument, 0, 1006},
	{"tls-crl-checkall", no_argument, 0, 1007},
	{"tls-cert-blacklist", required_argument, 0, 1008},
	{"tls-keyfile", required_argument, 0, 1010},
	{"tls-certfile", required_argument, 0, 1011},
	{"tls-keyfile-password", optional_argument, 0, 1012},
	{"threadpoolsize", required_argument, 0, 'z'},
	{"outputmode", required_argument, 0, 'o'},
	// -n takes no value, so a cluster such as -nc still works. The long option takes one, which 9.3 required, and
	// ignores it.
	{"outputtypes", optional_argument, 0, 'n'},
	{"blob-limit", required_argument, 0, 1020},
	{"fail-on-skipped", no_argument, 0, 1021},
	{"timeout", required_argument, 0, 'T'},
	{"socket-timeout", required_argument, 0, 1013},
	{"udfuser", required_argument, 0, 'u'},
	{"sa-address", required_argument, 0, 1015},
	{"sa-port", required_argument, 0, 1016},
	{"sa-timeout", required_argument, 0, 1017},
	{"sa-cafile", required_argument, 0, 1018},
	{"sa-ca-file", required_argument, 0, 1019},

	// Legacy
	{"tlsEnable", no_argument, 0, 1000},
	{"tlsEncryptOnly", no_argument, 0, 1001},
	{"tlsCaFile", required_argument, 0, 1002},
	{"tlsCaPath", required_argument, 0, 1003},
	{"tlsProtocols", required_argument, 0, 1004},
	{"tlsCipherSuite", required_argument, 0, 1005},
	{"tlsCrlCheck", no_argument, 0, 1006},
	{"tlsCrlCheckAll", no_argument, 0, 1007},
	{"tlsCertBlackList", required_argument, 0, 1008},
	{"tlsLogSessionInfo", no_argument, 0, 1009},
	{"tlsKeyFile", required_argument, 0, 1010},
	{"tlsCertFile", required_argument, 0, 1011},

	{0, 0, 0, 0}
};


//=========================================================
// Forward Declarations.
//
static bool print_option(uint16_t i);
static bool set(uint16_t i, char* value);
static void option_apply(asql_config* c, size_t i);
static char* safe_strdup(char* in, char* val);
static bool parse_int(const char* str, long min, long max, int* val);
static bool option_int(const char* opt, const char* str, long min, long max, int* val);

static bool sa_parse_timeout(const char* str, int* timeout_ms);
static const char* sa_expected(const char* name);
static const char* sa_apply(asql_sa_config* sa, const char* address, const char* port);
static void sa_set_cafile(asql_sa_config* sa, const char* path, const char* opt);

static bool config_str(toml_table_t* curtab, const char* name, char** ptr);
static bool config_int(toml_table_t* curtab, const char* name, int* ptr, int min, int max, const char* section,
		char errbuf[]);
static bool config_bool(toml_table_t* curtab, const char* name, bool* ptr);
static bool config_cluster(toml_table_t* conftab, asql_config* c, const char* instance, char errbuf[]);
static bool config_aql(toml_table_t* conftab, asql_config* c, const char* instance, char errbuf[]);
static bool config_secret_agent(toml_table_t* conftab, asql_config* c, const char* instance, char errbuf[]);
static bool config_include(toml_table_t* conftab, asql_config* c, const char* instance, int level);

static void config_skipped(asql_config* c, const char* path, const char* reason);
static bool config_open_failed(asql_config* c, const char* fname, conf_file_kind kind, int err);
static bool user_config_path(char* path, size_t size);

static bool config_from_dir(asql_config* c, const char* instance, const char* dirname, int level, bool named);
static void dir_walks_free(void);
static bool config_from_file(asql_config* c, const char* instance, const char* fname, int level,
		conf_file_kind kind);
static bool config_from_files(asql_config* c, const char* instance, const char* cmd_config_fname);
static void config_default(asql_config* c, const char* instance);

// DEBUG
// static void print_base_config(asql_config* c);
//=========================================================
// Public API.
//

void
print_config_file_option()
{
	fprintf(stdout, "\n");
	fprintf(stdout, "Configuration File Allowed Options\n");
	fprintf(stdout, "----------------------------------\n\n");
	fprintf(stdout, "[cluster]\n");
	fprintf(stdout, " -h, --host=HOST\n");
	fprintf(stdout, "                      HOST is \"<host1>[:<tlsname1>][:<port1>],...\" \n");
	fprintf(stdout, "                      Server seed hostnames or IP addresses. The tlsname is \n");
	fprintf(stdout, "                      only used when connecting with a secure TLS enabled \n");
	fprintf(stdout, "                      server. Default: localhost:3000\n");
	fprintf(stdout, "                      Examples:\n");
	fprintf(stdout, "                        host1\n");
	fprintf(stdout, "                        host1:3000,host2:3000\n");
	fprintf(stdout, "                        192.168.1.10:cert1:3000,192.168.1.20:cert2:3000\n");
	fprintf(stdout, " --services-alternate\n");
	fprintf(stdout, "                      Use to connect to alternate access address when the \n");
	fprintf(stdout, "                      cluster's nodes publish IP addresses through access-address \n");
	fprintf(stdout, "                      which are not accessible over WAN and alternate IP addresses \n");
	fprintf(stdout, "                      accessible over WAN through alternate-access-address. Default: false.\n");
	fprintf(stdout, " -p, --port=PORT Server default port. Default: 3000\n");
	fprintf(stdout, " -U, --user=USER User name used to authenticate with cluster. Default: none\n");
	fprintf(stdout, " -P, --password\n");
	fprintf(stdout, "                      Password used to authenticate with cluster. Default: none\n"
                    "                      It can be one of the following:\n"
                    "                      1) Environment variable: 'env:<VAR>', used exactly as set\n"
                    "                      2) Base64 encoded environment variable: 'env-b64:<VAR>'\n"
                    "                      3) Base64 encoded string: 'b64:<BASE64>'\n"
                    "                      4) File: 'file:<PATH>', the whole file less one trailing '\\n' or\n"
                    "                         '\\r\\n'. PATH should name a regular file.\n"
                    "                      5) Aerospike Secret Agent: 'secrets:<resource>:<key>'\n"
                    "                      6) String: 'PASSWORD'\n"
                    "                      Prefixes are case-sensitive. A base64 value may be line wrapped,\n"
                    "                      and one trailing newline is dropped after decoding. A 'b64:' value\n"
                    "                      on the command line is as visible as a literal password.\n"
                    "                      A password that itself begins with 'env:', 'env-b64:', 'b64:',\n"
                    "                      'file:' or 'secrets:' must be given as 'b64:' or typed at the\n"
                    "                      prompt.\n"
                    "                      The password is read only when a user is set and the auth mode is\n"
                    "                      not PKI. It must be at most 63 bytes.\n"
                    "                      A value fetched with 'secrets:' is used as-is.\n"
                    "                      User will be prompted on command line if -P specified and no\n"
                    "                      password is given. The typed password is used as is. With no\n"
                    "                      terminal, the password is read from one line of stdin and has\n"
                    "                      surrounding whitespace trimmed.\n");
	fprintf(stdout, " --auth\n");
	fprintf(stdout, "                      Set authentication mode when user/password is defined. Modes are\n");
	fprintf(stdout, "                      (INTERNAL, EXTERNAL, EXTERNAL_INSECURE, PKI). Default: INTERNAL\n");
	fprintf(stdout, "                      This mode must be set EXTERNAL when using LDAP\n");
	fprintf(stdout, " --tls-enable         Enable TLS on connections. By default TLS is disabled.\n");
	// Deprecated
	//fprintf(stdout, " --tls-encrypt-only   Disable TLS certificate verification.\n");
	fprintf(stdout, " --tls-name=TLS_NAME\n");
	fprintf(stdout, "                      TLS name for the hosts that don't give one in --host.\n"
                    "                      The server's certificate should name it as a DNS or IP\n"
                    "                      subject alternative name. A match on the certificate's\n"
                    "                      CN alone still connects, with a deprecation warning.\n");
	fprintf(stdout, " --tls-cafile=TLS_CAFILE\n");
	fprintf(stdout, "                      Path to a trusted CA certificate file.\n");
	fprintf(stdout, " --tls-capath=TLS_CAPATH.\n");
	fprintf(stdout, "                      Path to a directory of trusted CA certificates.\n");
	fprintf(stdout, " --tls-protocols=TLS_PROTOCOLS\n");
	fprintf(stdout, "                      TLS versions to offer: TLSv1, TLSv1.1, TLSv1.2, TLSv1.3,\n"
                    "                      or all (TLS 1.0 to 1.3), separated by commas or spaces.\n"
                    "                      A version without a prefix sets the list, and must come\n"
                    "                      first. '+' or '-' before a version adds or removes it,\n"
                    "                      as in \"TLSv1.2,+TLSv1.3\". Each connection uses the\n"
                    "                      highest version that both aql and the server allow.\n"
                    "                      TLSv1 and TLSv1.1 are deprecated, and Aerospike Database\n"
                    "                      9.0.0 removes them.\n"
                    "                      Default: TLSv1.2,+TLSv1.3\n");
	fprintf(stdout, " --tls-cipher-suite=TLS_CIPHER_SUITE\n");
	fprintf(stdout, "                      Cipher suites to allow, separated by colons. For TLS 1.2\n"
                    "                      and older, the format is OpenSSL's cipher list format,\n"
                    "                      documented at\n"
                    "                      https://docs.openssl.org/master/man1/openssl-ciphers/.\n"
                    "                      For TLS 1.3, name suites that start with TLS_, such as\n"
                    "                      TLS_AES_256_GCM_SHA384, without '!', '-' or '+'. A list\n"
                    "                      with no TLS 1.3 suite leaves TLS 1.3 on OpenSSL's\n"
                    "                      default suites, with a warning. A list of only TLS 1.3\n"
                    "                      suites needs --tls-protocols=TLSv1.3.\n"
                    "                      Default: OpenSSL's default suites\n");
	fprintf(stdout, " --tls-keyfile=TLS_KEYFILE\n");
	fprintf(stdout, "                      Path to the key for mutual authentication (if\n"
                    "                      Aerospike Cluster is supporting it). With OpenSSL in FIPS\n"
                    "                      mode, an encrypted key must be PKCS#8: the traditional PEM\n"
                    "                      encryption fails to load.\n");
	fprintf(stdout, " --tls-keyfile-password=TLS_KEYFILE_PASSWORD\n");
	fprintf(stdout, "                      Password to load protected tls-keyfile.\n"
                    "                      It can be one of the following:\n"
                    "                      1) Environment variable: 'env:<VAR>', used exactly as set\n"
                    "                      2) Base64 encoded environment variable: 'env-b64:<VAR>'\n"
                    "                      3) Base64 encoded string: 'b64:<BASE64>'\n"
                    "                      4) File: 'file:<PATH>', the first line of the file\n"
                    "                      5) Aerospike Secret Agent: 'secrets:<resource>:<key>'\n"
                    "                      6) String: 'PASSWORD'\n"
                    "                      Prefixes are case-sensitive. A base64 value may be line wrapped,\n"
                    "                      and one trailing newline is dropped after decoding.\n"
                    "                      A password that itself begins with 'env:', 'env-b64:', 'b64:',\n"
                    "                      'file:' or 'secrets:' must be given as 'b64:'.\n"
                    "                      Surrounding whitespace is trimmed before the form is read. A\n"
                    "                      password with surrounding whitespace must be given as 'b64:'.\n"
                    "                      The password is read only when a key file is set. It must be at\n"
                    "                      most 1024 bytes.\n"
                    "                      A value fetched with 'secrets:' is used as-is.\n"
                    "                      Default: none\n"
                    "                      User will be prompted on command line if --tls-keyfile-password\n"
                    "                      specified and no password is given. The typed password\n"
                    "                      accepts the forms above except 'secrets:'.\n"
                    "                      With no terminal, the password is read from one line of stdin.\n");
	fprintf(stdout, " --tls-certfile=TLS_CERTFILE <path>\n");
	fprintf(stdout, "                      Path to the chain file for mutual authentication (if\n"
                    "                      Aerospike Cluster is supporting it).\n");
	fprintf(stdout, " --tls-cert-blacklist <path> (DEPRECATED)\n");
	fprintf(stdout, "                      Path to a certificate\n"
					" 					   blacklist file. The file should contain one line for\n"
					"					   each blacklisted certificate. Each line starts with\n" 
					"					   the certificate serial number expressed in hex. Each\n" 
					"					   entry may optionally specify the issuer name of the\n" 
					"					   certificate (serial numbers are only required to be\n" 
					"					   unique per issuer).Example: 867EC87482B2\n"
					"					   /C=US/ST=CA/O=Acme/OU=Engineering/CN=TestChainCA\n");

	fprintf(stdout, " --tls-crl-check      Enable CRL checking for leaf certificate. An error\n"
                	"                      occurs if a valid CRL files cannot be found in\n"
                    "                      tls_capath.\n");
	fprintf(stdout, " --tls-crl-checkall   Enable CRL checking for entire certificate chain. An\n"
                	"                      error occurs if a valid CRL files cannot be found in\n"
                    "                      tls_capath.\n");

	fprintf(stdout, "[aql]\n");
	fprintf(stdout, " -z, --threadpoolsize=count\n");
	fprintf(stdout, "                      Set the number of client threads used to talk to the\n");
  	fprintf(stdout, "                      server. Default: 16\n");
	fprintf(stdout, " -o, --outputmode=mode\n");
	fprintf(stdout, "                      Set the output mode. (json | table | raw | mute)\n");
	fprintf(stdout, "                      In json, a map key that isn't a string is named by its\n"
                    "                      text: \"7\" for the integer 7, and every byte of a blob\n"
                    "                      in hex, as BLOB(0001ABFF). A map with two keys of the\n"
                    "                      same text, such as 7 and \"7\", is an array of [key, value]\n"
                    "                      pairs. A blob value is {\"$blob\": \"<base64>\"}, with a\n"
                    "                      \"type\" for one a language serialized, such as \"java\", and\n"
                    "                      a HyperLogLog is {\"$hll\": \"<base64>\"}. A vector is\n"
                    "                      {\"$vector\": [<every value>], \"type\": \"float32\"}, and\n"
                    "                      GeoJSON is {\"$geojson\": {\"type\": \"Point\", ...}}.\n"
                    "                      These forms don't change with -n. A bin name or string map\n"
                    "                      key that starts with $ gets a backslash in front, as \\$blob,\n"
                    "                      so it can't be taken for them, and one that starts with a\n"
                    "                      backslash gets another. A double is the shortest number\n"
                    "                      that reads back as the same double, as 0.1, and a vector's\n"
                    "                      float the shortest that reads back as the same float.\n"
                    "                      In every mode, a bin named PK is shown as \\PK, apart from\n"
                    "                      the record's key, PK, and a bin name that starts with a\n"
                    "                      backslash gets another.\n");
	fprintf(stdout, "                      Default: table\n");
	fprintf(stdout, " -n, --outputtypes    Disable outputting types for values (e.g., GeoJSON, JSON)\n");
	fprintf(stdout, "                      to distinguish them from generic strings, in table and\n");
	fprintf(stdout, "                      raw output. Takes no value.\n");
	fprintf(stdout, " --blob-limit=bytes   Show at most this many bytes of a blob in table and raw\n"
                    "                      output, as BLOB(<size> B: <hex>...), and of a vector's\n"
                    "                      values, as VECTOR(float32[768]: 0.12, -0.5, ...), at least\n"
                    "                      one value. 0 shows every byte and value.\n"
                    "                      JSON output always shows every byte.\n"
                    "                      Default: 32 at a terminal, otherwise 0. A pseudo-terminal,\n"
                    "                      as under ssh -t or docker exec -t, is a terminal.\n");
	fprintf(stdout, " --fail-on-skipped    Stop, before a password is read or aql connects, when a\n"
                    "                      config file was skipped: a default file, or one in an\n"
                    "                      include directory, that couldn't be read, or one in an\n"
                    "                      include directory that wasn't a regular file. Takes no\n"
                    "                      value. In a config file: fail-on-skipped = true, in\n"
                    "                      [aql]. Default: false\n");
	fprintf(stdout, " -T, --timeout=ms     Set the timeout (ms) for commands. Default: 1000\n");
	fprintf(stdout, " --socket-timeout=ms  Set the socket idle timeout (ms) for commands.\n");
	fprintf(stdout, "                      Default: same as C client\n");
	fprintf(stdout, "                      Default for scan/query: 30000ms\n");
	fprintf(stdout, "                      Default for other commands: 0 (no socket idle time limit)\n");
	fprintf(stdout, " -u, --udfuser=path   Path to User managed UDF modules.\n");
	fprintf(stdout, "                      Default: /opt/aerospike/usr/udf/lua\n");

	fprintf(stdout, "[secret-agent]\n");
	fprintf(stdout, " Aerospike Secret Agent used for 'secrets:<resource>:<key>' passwords.\n");
	fprintf(stdout, " In a config file, set these in the [secret-agent] section as sa-address,\n");
	fprintf(stdout, " sa-port, sa-timeout and sa-ca-file.\n");
	fprintf(stdout, " With --instance, a [secret-agent_<instance>] section replaces [secret-agent]\n");
	fprintf(stdout, " whole: none of its keys are kept, so repeat each one, sa-ca-file above all.\n");
	fprintf(stdout, " --sa-address=HOST\n");
	fprintf(stdout, "                      HOST is \"<host>[:<port>]\" or \"[<ipv6>][:<port>]\".\n");
	fprintf(stdout, "                      Secret Agent hostname or IP address.\n");
	fprintf(stdout, "                      Default: 127.0.0.1:3005\n");
	fprintf(stdout, " --sa-port=PORT       Secret Agent port, 1 to 65535. Overrides a port in --sa-address.\n");
	fprintf(stdout, "                      Default: 3005\n");
	fprintf(stdout, " --sa-timeout=ms      Timeout in milliseconds for Secret Agent requests, an integer\n");
	fprintf(stdout, "                      from 1 to 2147483647.\n");
	fprintf(stdout, "                      Default: 1000\n");
	fprintf(stdout, " --sa-ca-file=path    Path to a CA certificate file. Enables TLS to the Secret\n");
	fprintf(stdout, "                      Agent and verifies its certificate against this CA. The\n");
	fprintf(stdout, "                      agent's hostname or IP address must be in the certificate.\n");
	fprintf(stdout, "                      Default: none\n");
}

void
print_config_help(int argc, char* argv[])
{
	print_version();
	fprintf(stdout, "\n");
	fprintf(stdout, "Usage: aql [OPTIONS]\n");
	fprintf(stdout, "------------------------------------------------------------------------------");
	fprintf(stdout, "\n");
	fprintf(stdout, " -V, --version        Print AQL version information.\n");
	fprintf(stdout, " -O, --options        Print command-line options message.\n");
	fprintf(stdout, " -E, --help           Print command-line options message and AQL commands \n");
	fprintf(stdout, "                      documentation.\n");
	fprintf(stdout, " -c, --command=cmd    Execute the specified command.\n");
	fprintf(stdout, " -f, --file=path      Execute the commands in the specified file.\n");


	// Base Config
	fprintf(stdout, " -e, --echo           Enable echoing of commands. Default: disabled\n");
	fprintf(stdout, " -v, --verbose        Enable verbose output. Default: disabled\n");
	print_config_file_option();

	fprintf(stdout, "\n\n");
	fprintf(stdout, "Default configuration files are read from the following files in the given order:\n");
	fprintf(stdout, "/etc/aerospike/astools.conf ~/.aerospike/astools.conf\n");
	fprintf(stdout, "The following sections are read: (cluster aql secret-agent include)\n");
	fprintf(stdout, "The following options effect configuration file behavior\n");
	fprintf(stdout, " --no-config-file \n");
	fprintf(stdout, "                      Do not read any config file. Default: disabled\n");
	fprintf(stdout, " --instance=name\n");
	fprintf(stdout, "                      Section with these instance is read. e.g in case instance `a` is specified\n");
	fprintf(stdout, "                      sections cluster_a, aql_a, secret-agent_a is read.\n");
	fprintf(stdout, "                      aql_a and secret-agent_a replace aql and secret-agent whole: repeat\n");
	fprintf(stdout, "                      every key they need, sa-ca-file above all.\n");
	fprintf(stdout, " --config-file=path\n");
	fprintf(stdout, "                      Read this file after default configuration file.\n");
	fprintf(stdout, " --only-config-file=path\n");
	fprintf(stdout, "                      Read only this configuration file.\n");
	fprintf(stdout, "A file that --config-file, --only-config-file or [include] file names must be\n");
	fprintf(stdout, "read and parsed, and a directory that [include] directory names must be\n");
	fprintf(stdout, "opened, or aql stops. That holds wherever the [include] is, in a default\n");
	fprintf(stdout, "configuration file too. Any other file that can be read, a default\n");
	fprintf(stdout, "configuration file or a file in an include directory or in a directory in\n");
	fprintf(stdout, "it, must load whole too: a parse error, a value aql refuses or a key it\n");
	fprintf(stdout, "doesn't know stops aql. A default configuration file that isn't there is\n");
	fprintf(stdout, "passed over. One that can't be read is skipped, as is a file in an include\n");
	fprintf(stdout, "directory that can't be read or isn't a regular file, and a directory in it\n");
	fprintf(stdout, "that can't be opened. After a skip, 'secrets:' passwords are refused: the file\n");
	fprintf(stdout, "may have held the [secret-agent] section. aql goes on without a skipped file's\n");
	fprintf(stdout, "settings: TLS settings in it are lost, and aql connects without TLS. Name a\n");
	fprintf(stdout, "file that must load with [include] file, or set fail-on-skipped. An include\n");
	fprintf(stdout, "directory's files are read in the order of their paths, sorted byte by byte:\n");
	fprintf(stdout, "where two set the same key, the one whose path sorts last wins.\n");
	fprintf(stdout, "Files an editor or a package manager leaves there are passed over: vim's swap\n");
	fprintf(stdout, "files (.NAME.swp), emacs' .#NAME and #NAME#, and names that end with '~',\n");
	fprintf(stdout, ".rpmsave, .rpmnew, .rpmorig, .dpkg-old, .dpkg-new or .dpkg-dist.\n");
	fprintf(stdout, "\n\n");
}

bool
config_init(asql_config* conf, int argc, char* argv[], char** cmd, char** fname, bool* print_only)
{

	// Check print_only options like help and version
	// If found then print respective information, set print_only to true and return
	int optcase;

	// option string should start with '-' to avoid argv permutation
	// we need same argv sequence in third check to support space separated optional argument value
	while ((optcase = getopt_long(argc, argv,
					"-OVEf:I:C:Nevh:c:p:A:U:P::z:o:nT:u:St:i",
					options, 0)) != -1) {
		switch (optcase) {
			case 'O':
				print_config_help(argc, argv);
				*print_only = true;
				return true;

			case 'V':
				print_version();
				*print_only = true;
				return true;

			case 'E':
				print_help(NULL, true);
				*print_only = true;
				return true;
		}
	}

	// Read Config file and instance name in case passed
	// as command line option
	char* config_fname = NULL;
	char* instance = NULL;
	bool read_conf_files = true;
	bool read_only_conf_file = false;
	optind = 0;
	while ((optcase = getopt_long(argc, argv,
					"-OVEf:I:C:Nevh:c:p:A:U:P::z:o:nT:u:s:St:i",
					options, 0)) != -1) {
		switch (optcase) {
			case 'C':
				config_fname = optarg;
				break;

			case 'I':
				instance = optarg;
				break;

			case 'N':
				read_conf_files = false;
				break;

			case 'Y':
				config_fname = optarg;
				read_only_conf_file = true;
				break;

		}
	}

	config_default(conf, instance);

	if (read_conf_files) {
		bool loaded = read_only_conf_file ? config_from_file(conf, instance, config_fname, 0, CONF_NAMED) :
				config_from_files(conf, instance, config_fname);

		dir_walks_free();

		if (! loaded) {
			return false;
		}
	} else {
		// --config-file would be ignored, so it's refused too.
		if (config_fname) {
			fprintf(stderr, "--no-config-file and %s are mutually exclusive option. Please enable only one.\n",
					read_only_conf_file ? "only-config-file" : "config-file");
			return false;
		}
	}

	// DEBUG
	// print_base_config(conf);
	asql_base_config* base = &conf->base;
	const char* sa_address = NULL;
	const char* sa_port = NULL;
	const char* sa_ca_file = NULL;
	const char* sa_cafile = NULL;

	// Reset to optind (internal variable)
	// to parse all options again
	optind = 0;
	while ((optcase = getopt_long(argc, argv,
					"OVEf:I:C:NY:evh:c:p:A:U:P::z:o:nT:u:St:i",
					options, 0)) != -1) {
		switch (optcase) {

			// Non Config Options (other than help and version)


			case 'c':
				*cmd = optarg;
				break;

			case 'f':
				*fname = optarg;
				break;

				// ignore instance and config file
				// name in second iteration
			case 'C':
			case 'I':
			case 'N':
			case 'Y':
				break;

				// Config option
			case 'e':
				base->echo = true;
				break;

			case 'v':
				base->verbose = true;
				break;

			case 'h':
				base->host = safe_strdup(base->host, optarg);
				break;

			case 1014:
				base->tls_name = safe_strdup(base->tls_name, optarg);
				break;

			case 'a':
				base->use_services_alternate = true;
				break;

			case 'p':
				// The C client takes a 16-bit port, so a larger number would wrap around.
				if (! option_int("--port", optarg, 1, 65535, &base->port)) {
					return false;
				}
				break;

			case 'U':
				base->user = safe_strdup(base->user, optarg);
				break;

			case 'P':
				base->password_from_config = false;

				if (optarg) {
					base->password =  safe_strdup(base->password, optarg);
				} else {
					if (optind < argc && NULL != argv[optind] && '-' != argv[optind][0] ) {
						// space separated argument value
						base->password = safe_strdup(base->password, argv[optind++]);
					} else {
						// no input value, need to prompt
						base->password = safe_strdup(base->password, DEFAULTPASSWORD);
					}
				}
				break;

			case 'A':
				base->auth_mode = safe_strdup(base->auth_mode, optarg);
				break;

			case 1000:
				base->tls.enable = true;
				break;

			case 1001:
				// encrypt only is deprecated
				break;

			case 1002:
				base->tls.cafile = safe_strdup(base->tls.cafile, optarg);
				break;

			case 1003:
				base->tls.capath = safe_strdup(base->tls.capath, optarg);
				break;

			case 1004:
				base->tls.protocols = safe_strdup(base->tls.protocols, optarg);
				break;

			case 1005:
				base->tls.cipher_suite = safe_strdup(base->tls.cipher_suite,
						optarg);
				break;

			case 1006:
				base->tls.crl_check = true;
				break;

			case 1007:
				base->tls.crl_check_all = true;
				break;

			case 1008:
				base->tls.cert_blacklist = safe_strdup(
						base->tls.cert_blacklist, optarg);
				fprintf(stderr, "Warning: --tls-cert-blacklist is deprecated and will be removed in the next release.  Use a crl instead.\n\n");
				break;

			case 1010:
				base->tls.keyfile = safe_strdup(base->tls.keyfile, optarg);
				break;

			case 1012:
				base->tls_keyfile_pw_from_config = false;

				if (optarg) {
					base->tls.keyfile_pw = safe_strdup(base->tls.keyfile_pw, optarg);;
				} else {
                                        if (optind < argc && NULL != argv[optind] && '-' != argv[optind][0] ) {
						// space separated argument value
                                                base->tls.keyfile_pw = safe_strdup(base->tls.keyfile_pw, argv[optind++]);
                                        } else {
						// no input value, need to prompt
                                                base->tls.keyfile_pw = safe_strdup(base->tls.keyfile_pw, DEFAULTPASSWORD);
                                        }

				}
				break;

			case 1011:
				base->tls.certfile = safe_strdup(base->tls.certfile, optarg);
				break;

			case 'z':
				if (! option_int("--threadpoolsize", optarg, INT_MIN, INT_MAX, &base->threadpoolsize)) {
					return false;
				}
				break;

			case 'o':
				if (!strcasecmp(optarg, "json")) {
					base->outputmode = JSON;
				}
				else if (!strcasecmp(optarg, "raw")) {
					base->outputmode = RAW;
				}
				else if (!strcasecmp(optarg, "mute")) {
					base->outputmode = MUTE;
				}
				else {
					base->outputmode = TABLE;
				}
				break;

			case 'n':
				// As in 9.3, any value turns types off.
				if (optarg) {
					fprintf(stderr, "--outputtypes takes no value; types are off\n");
				}
				base->outputtypes = false;
				break;

			case 'T':
				if (! option_int("--timeout", optarg, 0, INT_MAX, &base->timeout_ms)) {
					return false;
				}
				break;

			case 1013:
				if (! option_int("--socket-timeout", optarg, INT_MIN, INT_MAX, &base->socket_timeout_ms)) {
					return false;
				}
				break;

			case 1020:
				if (! option_int("--blob-limit", optarg, 0, INT_MAX, &base->blob_limit)) {
					return false;
				}
				break;

			case 1021:
				base->fail_on_skipped = true;
				break;

			case 'u':
				if (! lua_userpath_fits(optarg)) {
					fprintf(stderr, "--udfuser: path is longer than %d bytes\n", AS_CONFIG_PATH_MAX_LEN);
					return false;
				}

				base->lua_userpath = safe_strdup(base->lua_userpath, optarg);
				break;

			case 1015:
				sa_address = optarg;
				break;

			case 1016:
				sa_port = optarg;
				break;

			case 1017:
				if (! sa_parse_timeout(optarg, &base->sa.timeout_ms)) {
					fprintf(stderr, "--sa-timeout: invalid value \"%s\", expected " SA_TIMEOUT_EXPECTED "\n",
							optarg);
					return false;
				}
				break;

			case 1018:
				sa_cafile = optarg;
				fprintf(stderr, "Warning: Argument --sa-cafile is deprecated. Use --sa-ca-file instead.\n");
				break;

			case 1019:
				sa_ca_file = optarg;
				break;

			default:
				print_config_help(argc, argv);
				return false;
		}
	}

	const char* bad_sa_option = sa_apply(&base->sa, sa_address, sa_port);

	if (bad_sa_option) {
		fprintf(stderr, "--%s: invalid value \"%s\", expected %s\n", bad_sa_option,
				strcmp(bad_sa_option, "sa-port") == 0 ? sa_port : sa_address, sa_expected(bad_sa_option));
		return false;
	}

	const char* ca_option = sa_ca_file ? "--sa-ca-file" : "--sa-cafile";
	const char* ca_file = sa_ca_file ? sa_ca_file : sa_cafile;

	if (ca_file && ca_file[0] == '\0') {
		fprintf(stderr, "%s: invalid value \"\", expected " SA_CA_FILE_EXPECTED "\n", ca_option);
		return false;
	}

	if (ca_file) {
		sa_set_cafile(&base->sa, ca_file, ca_option);
	}

	// Before a password is read or asked for, a Secret Agent is asked, or aql connects. A skipped file may have
	// held the TLS settings, and aql would connect without them. The "Skipped config file" lines name each one.
	if (base->files_skipped && base->fail_on_skipped) {
		fprintf(stderr, "Error: a config file was skipped, and fail-on-skipped is set\n");
		return false;
	}

	switch (base->outputmode) {
		case JSON:
			g_renderer = &json_renderer;
			break;
		case RAW:
			g_renderer = &raw_renderer;
			break;
		case MUTE:
			g_renderer = &no_renderer;
			break;
		default:
			g_renderer = &table_renderer;
			break;
	}

	// Print Connection statistics only for interactive case.
	if (! *cmd && ! *fname) {
		if (instance) {
			fprintf(stdout, "Instance:     %s\n", instance);
		}
		fprintf(stdout, "Seed:         %s\n", conf->base.host);
		fprintf(stdout, "User:         %s\n", conf->base.user
				? conf->base.user : "None");

		if (read_only_conf_file) {
			fprintf(stdout, "Config File:  %s\n", config_fname);
		} else if (read_conf_files) {
			// config_from_files() has already refused a HOME that's too long.
			char user_config_fname[PATH_MAX];

			user_config_path(user_config_fname, sizeof(user_config_fname));
			fprintf(stdout, "Config File:  /etc/aerospike/astools.conf%s%s%s%s\n",
					user_config_fname[0] ? " " : "", user_config_fname,
					config_fname ? " " : "", config_fname ? config_fname : "");
		} else {
			fprintf(stdout, "Config File:  None\n");
		}
	}

	return true;
}

void
config_free(asql_config* conf)
{
	asql_base_config* base = &conf->base;

	if (base->host) {
		free(base->host);
	}

	if (base->tls_name) {
		free(base->tls_name);
	}

	if (base->user) {
		free(base->user);
	}

	password_free(base->password);
	free(base->auth_mode);

	// asql_init() passes the TLS settings to the client, which frees them, and empties them here. Before then,
	// as when aql stops early, they're freed here.
	free(base->tls.cafile);
	free(base->tls.capath);
	free(base->tls.protocols);
	free(base->tls.cipher_suite);
	free(base->tls.cert_blacklist);
	free(base->tls.keyfile);
	password_free(base->tls.keyfile_pw);
	free(base->tls.certfile);
	memset(&base->tls, 0, sizeof(base->tls));

	if (base->lua_userpath) {
		free(base->lua_userpath);
	}

	free(base->sa.host);
	free(base->sa.port);
	free(base->sa.cafile);
	free(base->sa.cafile_opt);
	free(base->sa.skipped_file);
}

// Zeroes a buffer that held a password, in a way the compiler can't drop.
void
wipe(void* buf, size_t size)
{
	volatile uint8_t* p = buf;

	for (size_t i = 0; i < size; i++) {
		p[i] = 0;
	}
}

// Frees a string that may hold a password, wiping it first.
void
password_free(char* pw)
{
	if (pw) {
		wipe(pw, strlen(pw) + 1);
		free(pw);
	}
}


void
print_option_help()
{
	const asql_set_option* table = g_asql_set_option_table;
	static const size_t indent_space = 8;
	size_t max_name_len = 0;
	for (size_t i = 0; table[i].offset >= 0; i++) {
		max_name_len = MAX(max_name_len, strlen(table[i].name));
	}

	char fmt[128];
	sprintf(fmt, "%%%zus%%-%zus", indent_space, max_name_len + indent_space);

	for (size_t i = 0; table[i].offset >= 0; i++) {

		const asql_set_option* option = table + i;
		fprintf(stdout, fmt, "", option->name);

		switch (option->type) {
			case ASQL_SET_OPTION_TYPE_BOOL: {
				if (option->help) {
					fprintf(stdout, "(true | false, default %s, %s)\n",
					        option->default_value ? "true": "false",
					        option->help);
				}
				else {
					fprintf(stdout, "(true | false, default %s)\n",
					        option->default_value ? "true": "false");
				}
			}
			break;

			case ASQL_SET_OPTION_TYPE_INT: {
				fprintf(stdout, "(%s, default: %d)\n", option->help,
				        option->default_value);
			}
			break;

			case ASQL_SET_OPTION_TYPE_ENUM: {
				fprintf(stdout, "(");
				for (size_t j = 0; option->enum_map[j].name; j++) {
					if (j > 0) {
						fprintf(stdout, " | ");
					}
					fprintf(stdout, "%s", option->enum_map[j].name);
				}
				fprintf(stdout, ", default %s)\n",
				        map_enum_to_string(option->enum_map,
				                           option->default_value));
			}
			break;

			case ASQL_SET_OPTION_TYPE_STRING: {
				fprintf(stdout, "%s, default : %s\n", option->help,
				        option->default_string);
			}
			break;

			default:
				break;
		}
	}
}

void
option_init(asql_config* c, struct asql_set_option_s* table)
{
	g_asql_set_option_table = table;

	for (size_t i = 0; table[i].offset >= 0; i++) {
		asql_set_option* option = table + i;
		void* ptr = PTR(c, option->offset);
		switch (option->type) {
			case ASQL_SET_OPTION_TYPE_BOOL:
				*((bool*)ptr) = option->default_value;
				break;
			case ASQL_SET_OPTION_TYPE_INT:
			case ASQL_SET_OPTION_TYPE_ENUM:
				*((int*)ptr) = option->default_value;
				break;
			case ASQL_SET_OPTION_TYPE_STRING: {
				*((char**)ptr)= strdup(option->default_string);
			}
				break;
			default:
				break;
		}
	}
}

void
option_free(struct asql_set_option_s* table)
{
	g_asql_set_option_table = table;

	for (size_t i = 0; table[i].offset >= 0; i++) {
		asql_set_option* option = table + i;
		switch (option->type) {
			case ASQL_SET_OPTION_TYPE_STRING: {
				free((char*)option->default_string);
			}
				break;
			default:
				break;
		}
	}
}


// normal automatic config handling
bool
option_set(asql_config* c, char* name, char* value)
{
	const asql_set_option* table = g_asql_set_option_table;
	size_t i = 0;
	for (; table[i].offset > 0; i++) {
		if (strcasecmp(name, table[i].name) != 0) {
			continue;
		}
		break;
	}
	if (table[i].offset < 0) {
		return false;
	}

	if (! set(i, value)) {
		return false;
	}

	option_apply(c, i);
	print_option(i);
	return true;
}

bool
option_reset(asql_config* c, char* name)
{
	const asql_set_option* table = g_asql_set_option_table;
	size_t i = 0;
	for (; table[i].offset >= 0; i++) {
		if (strcasecmp(name, table[i].name) != 0) {
			continue;
		}
		break;
	}
	if (table[i].offset < 0) {
		return false;
	}

	void* ptr = PTR(g_config, table[i].offset);
	switch (table[i].type) {
		case ASQL_SET_OPTION_TYPE_BOOL:
			*((bool*)ptr) = table[i].default_value;
			break;
		case ASQL_SET_OPTION_TYPE_INT:
			*((int*)ptr) = table[i].default_value;
			break;
		case ASQL_SET_OPTION_TYPE_ENUM:
			*((int*)ptr) = table[i].default_value;
			break;
		case ASQL_SET_OPTION_TYPE_STRING:
			free(*((char**)ptr));
			*((char**)ptr) = strdup(table[i].default_string);
			break;
		default:
			return false;
	}

	option_apply(c, i);
	print_option(i);
	return true;
}

// True for a path the C client's Lua config can hold whole.
bool
lua_userpath_fits(const char* path)
{
	return strlen(path) <= AS_CONFIG_PATH_MAX_LEN;
}

// The C client's log level for VERBOSE, the same from -v or its absence as from SET and RESET.
void
verbose_set_log_level(bool verbose)
{
	as_log_set_level(verbose ? AS_LOG_LEVEL_DEBUG : AS_LOG_LEVEL_WARN);
}

bool
option_get(asql_config* c, char* name)
{
	const asql_set_option* table = g_asql_set_option_table;

	if (!strcasecmp(name, "all")) {
		size_t i = 0;
		for (; table[i].offset >= 0; i++) {
			print_option(i);
		}
		return true;
	}

	size_t i = 0;
	for (; table[i].offset >= 0; i++) {
		if (strcasecmp(name, table[i].name) != 0) {
			continue;
		}
		break;
	}

	if (table[i].offset < 0) {
		return false;
	}

	print_option(i);
	return true;
}


//=========================================================
// Local API.
//

static bool
print_option(uint16_t i)
{
	const asql_set_option* table = g_asql_set_option_table;
	void* ptr = PTR(g_config, table[i].offset);
	fprintf(stdout, "%s = ", table[i].name);
	switch (table[i].type) {
		case ASQL_SET_OPTION_TYPE_BOOL: {
			fprintf(stdout, "%s\n", *((bool*)ptr) ? "true": "false");
		}
			break;
		case ASQL_SET_OPTION_TYPE_INT: {
			fprintf(stdout, "%d\n", *((int*)ptr));
		}
			break;
		case ASQL_SET_OPTION_TYPE_ENUM: {
			fprintf(stdout, "%s\n", map_enum_to_string(table[i].enum_map,
			                          *(int*)ptr));
		}
			break;
		case ASQL_SET_OPTION_TYPE_STRING: {
			fprintf(stdout, "%s\n", *((char**)ptr));
		}
			break;
		default:
			return false;
	}
	return true;
}

static bool
set(uint16_t i, char* value)
{
	const asql_set_option* table = g_asql_set_option_table;
	void* ptr = PTR(g_config, table[i].offset);
	switch (table[i].type) {
		case ASQL_SET_OPTION_TYPE_BOOL: {
			if (!strcasecmp(value, "TRUE") || !strcasecmp(value, "T")
			        || !strcasecmp(value, "1")) {
				*((bool*)ptr) = true;
			}
			else if (!strcasecmp(value, "FALSE")
			        || !strcasecmp(value, "F")
			        || !strcasecmp(value, "0")) {
				*((bool*)ptr) = false;
			}
			else {
				return false;
			}
			break;
		}
		case ASQL_SET_OPTION_TYPE_INT: {
			// A value that isn't a whole decimal integer in the setting's range leaves the setting as it was.
			int ival;

			if (! parse_int(value, table[i].min, table[i].max, &ival)) {
				fprintf(stderr, "%s: invalid value \"%s\", expected an integer from %d to %d\n", table[i].name,
						value, table[i].min, table[i].max);
				return false;
			}

			*((int*)ptr) = ival;
			break;
		}
		case ASQL_SET_OPTION_TYPE_ENUM: {
			size_t j = 0;
			for (; table[i].enum_map[j].name; j++) {
				if (!strcasecmp(value, table[i].enum_map[j].name)) {
					*((int*)ptr) = (int)j;
					break;
				}
			}
			if (!table[i].enum_map[j].name) {
				return false;
			}
			break;
		}
		case ASQL_SET_OPTION_TYPE_STRING: {
			if (table[i].validate
					&& !table[i].validate((char*)value)) {
				return false;
			}

			free(*((char**)ptr));
			*((char**)ptr) = strdup(value);
			break;
		}
		default:
			return false;
	}
	return true;
}

// The side effects of a setting's new value, whether SET or RESET gave it.
static void
option_apply(asql_config* c, size_t i)
{
	const asql_set_option* table = g_asql_set_option_table;

	if (ASQL_SET_OPTION_IS_VAR(table[i], base.verbose)) {
		verbose_set_log_level(c->base.verbose);
	}
	else if (ASQL_SET_OPTION_IS_VAR(table[i], base.outputmode)) {
		if (c->base.outputmode == JSON) {
			g_renderer = &json_renderer;
		}
		else if (c->base.outputmode == TABLE) {
			g_renderer = &table_renderer;
		}
		else if (c->base.outputmode == RAW) {
			g_renderer = &raw_renderer;
		}
		else if (c->base.outputmode == MUTE) {
			g_renderer = &no_renderer;
		}
	}
	else if (ASQL_SET_OPTION_IS_VAR(table[i], base.lua_userpath)) {

		as_config_lua lua;
		as_config_lua_init(&lua);

		// SET has taken the quotes off a quoted path, and refused one that doesn't fit.
		snprintf(lua.user_path, sizeof(lua.user_path), "%s", c->base.lua_userpath);

		aerospike_init_lua(&lua);
	}
}

static bool
config_str(toml_table_t* curtab, const char* name, char** ptr)
{
	const char* value = toml_raw_in(curtab, name);
	if (! value) {
		return false;
	}

	// A value of another type leaves the old value as it was.
	char* sval;
	if (0 == toml_rtos(value, &sval)) {
		// The value it replaces may be a password.
		password_free(*ptr);
		*ptr = sval;
		return true;
	}
	return false;
}

// False for a value outside [min, max], which would otherwise wrap around in the int.
static bool
// A number out of range says what the range is, as the command line does. The caller reports any other error.
config_int(toml_table_t* curtab, const char* name, int* ptr, int min, int max, const char* section, char errbuf[])
{
	const char* value = toml_raw_in(curtab, name);
	if (! value) {
		return false;
	}

	int64_t ival;
	if (0 != toml_rtoi(value, &ival)) {
		return false;
	}

	if (ival < min || ival > max) {
		snprintf(errbuf, ERR_BUF_SIZE,
				"Invalid parameter value for `%s` in `%s` section: expected an integer from %d to %d.\n", name,
				section, min, max);
		return false;
	}

	*ptr = (int)ival;
	return true;
}

static bool
config_bool(toml_table_t* curtab, const char* name, bool* ptr)
{
	const char* value = toml_raw_in(curtab, name);
	if (! value) {
		return false;
	}

	int bval;
	if (0 == toml_rtob(value, &bval)) {
		*ptr = bval ? true : false;
		return true;
	}
	return false;
}

static bool
config_aql(toml_table_t* conftab, asql_config* c, const char* instance, char errbuf[])
{
	// Defaults to "aql" section in case present.
	toml_table_t* curtab = toml_table_in(conftab, "aql");

	char aql[256] = {"aql"};
	if (instance) {
		snprintf(aql, 255, "aql_%s", instance);
		// override if it exists otherwise use
		// default section
		if (toml_table_in(conftab, aql)) {
			curtab = toml_table_in(conftab, aql);
		}
	}

	if (! curtab) {
		return true;
	}

	const char* name;
	const char* value;

	for (int i = 0; 0 != (name = toml_key_in(curtab, i)); i++) {

		value = toml_raw_in(curtab, name);
		if (!value) {
			continue;
		}
		bool status;

		if (! strcasecmp("threadpoolsize", name)) {
			status = config_int(curtab, name, &c->base.threadpoolsize, INT_MIN, INT_MAX, aql, errbuf);

		} else if (! strcasecmp("outputmode", name)) {
			char* mode = NULL;
			status = config_str(curtab, name, &mode);
			if (status) {
				if (!strcasecmp(mode, "json")) {
					c->base.outputmode = JSON;
				}
				else if (!strcasecmp(mode, "raw")) {
					c->base.outputmode = RAW;
				}
				else if (!strcasecmp(mode, "mute")) {
					c->base.outputmode = MUTE;
				}
				else {
					c->base.outputmode = TABLE;
				}
				free(mode);
			}

		} else if (! strcasecmp("outputtypes", name)) {
			status = config_bool(curtab, name, &c->base.outputtypes);

		} else if (! strcasecmp("fail-on-skipped", name)) {
			status = config_bool(curtab, name, &c->base.fail_on_skipped);

		} else if (! strcasecmp("blob-limit", name)) {
			status = config_int(curtab, name, &c->base.blob_limit, 0, INT_MAX, aql, errbuf);

		} else if (! strcasecmp("timeout", name)) {
			status = config_int(curtab, name, &c->base.timeout_ms, 0, INT_MAX, aql, errbuf);

		} else if (! strcasecmp("socket-timeout", name)) {
			status = config_int(curtab, name, &c->base.socket_timeout_ms, INT_MIN, INT_MAX, aql, errbuf);

		} else if (! strcasecmp("udfuser", name)) {
			// Checked before it replaces the path, so a refused path is never in effect.
			char* path = NULL;
			status = config_str(curtab, name, &path);

			if (status && ! lua_userpath_fits(path)) {
				free(path);
				snprintf(errbuf, ERR_BUF_SIZE,
						"Invalid parameter value for `%s` in `%s` section: path is longer than %d bytes\n",
						name, aql, AS_CONFIG_PATH_MAX_LEN);
				return false;
			}

			if (status) {
				free(c->base.lua_userpath);
				c->base.lua_userpath = path;
			}

		} else {
			fprintf(stderr, "Unknown parameter `%s` in `%s` section\n", name,
					aql);
			return false;
		}

		if (! status) {
			if (! errbuf[0]) {
				snprintf(errbuf, ERR_BUF_SIZE, "Invalid parameter value for `%s` in `%s` section\n",
						name, aql);
			}
			return false;
		}
	}
	return true;
}

static bool
config_cluster(toml_table_t* conftab, asql_config* c, const char* instance, char errbuf[])
{
	// Defaults to "cluster" section in case present.
	toml_table_t* curtab = toml_table_in(conftab, "cluster");

	char cluster[256] = {"cluster"};
	if (instance) {
		snprintf(cluster, 255, "cluster_%s", instance);
		// No override for cluster section.
		curtab = toml_table_in(conftab, cluster);
	}

	if (! curtab) {
		return true;
	}

	const char* name;

	for (int i = 0; 0 != (name = toml_key_in(curtab, i)); i++) {

		bool status;

		if (! strcasecmp("host", name)) {
			status = config_str(curtab, name, &c->base.host);

		} else if (! strcasecmp("services-alternate",  name)) {
			status = config_bool(curtab, name, &c->base.use_services_alternate);

		} else if (! strcasecmp("port", name)) {
			status = config_int(curtab, name, &c->base.port, 1, 65535, cluster, errbuf);

		} else if (! strcasecmp("user", name)) {
			status = config_str(curtab, name, &c->base.user);

		} else if (! strcasecmp("password", name)) {
			status = config_str(curtab, name, (void*)&c->base.password);
			c->base.password_from_config = true;

		} else if (! strcasecmp("auth", name)) {
			status = config_str(curtab, name, &c->base.auth_mode);

		} else if (! strcasecmp("tls-enable", name)) {
			status = config_bool(curtab, name, &c->base.tls.enable);

		} else if (! strcasecmp("tls-name", name)) {
			status = config_str(curtab, name, &c->base.tls_name);

		} else if (! strcasecmp("tls-protocols", name)) {
			status = config_str(curtab, name, &c->base.tls.protocols);

		} else if (! strcasecmp("tls-cipher-suite", name)) {
			status = config_str(curtab, name, &c->base.tls.cipher_suite);

		} else if (! strcasecmp("tls-crl-check", name)) {
			status = config_bool(curtab, name, &c->base.tls.crl_check);

		} else if (! strcasecmp("tls-crl-check-all", name)) {
			status = config_bool(curtab, name, &c->base.tls.crl_check_all);

		} else if (! strcasecmp("tls-keyfile", name)) {
			status = config_str(curtab, name, &c->base.tls.keyfile);

		} else if (! strcasecmp("tls-keyfile-password", name)) {
			status = config_str(curtab, name, (void*)&c->base.tls.keyfile_pw);
			c->base.tls_keyfile_pw_from_config = true;

		} else if (! strcasecmp("tls-cafile", name)) {
			status = config_str(curtab, name, &c->base.tls.cafile);

		} else if (! strcasecmp("tls-capath", name)) {
			status = config_str(curtab, name, &c->base.tls.capath);

		} else if (! strcasecmp("tls-certfile", name)) {
			status = config_str(curtab, name, &c->base.tls.certfile);

		} else if (! strcasecmp("tls-cert-blacklist", name)) {
			status = config_str(curtab, name, &c->base.tls.cert_blacklist);
			fprintf(stderr, "Warning: --tls-cert-blacklist is deprecated and will be removed in the next release.  Use a crl instead.\n\n");
		} else {
			snprintf(errbuf, ERR_BUF_SIZE, "Unknown parameter `%s` in `%s` section.\n", name,
					cluster);
			return false;
		}

		if (! status) {
			if (! errbuf[0]) {
				snprintf(errbuf, ERR_BUF_SIZE, "Invalid parameter value for `%s` in `%s` section.\n",
						name, cluster);
			}
			return false;
		}
	}
	return true;
}

static bool
config_sa_port(toml_table_t* curtab, const char* name, char** ptr)
{
	if (config_str(curtab, name, ptr)) {
		return true;
	}

	int64_t ival;

	if (0 != toml_rtoi(toml_raw_in(curtab, name), &ival)) {
		return false;
	}

	char port[32];
	snprintf(port, sizeof(port), "%lld", (long long)ival);

	char* copy = strdup(port);

	if (copy == NULL) {
		return false;
	}

	free(*ptr);
	*ptr = copy;
	return true;
}

static bool
config_sa_timeout(toml_table_t* curtab, const char* name, int* ptr)
{
	char* str = NULL;

	if (config_str(curtab, name, &str)) {
		bool status = sa_parse_timeout(str, ptr);
		free(str);
		return status;
	}

	int64_t ival;

	if (0 != toml_rtoi(toml_raw_in(curtab, name), &ival) || ival < 1 || ival > INT_MAX) {
		return false;
	}

	*ptr = (int)ival;
	return true;
}

static void
config_sa_value_error(toml_table_t* curtab, const char* name, const char* section, char errbuf[])
{
	const char* raw = toml_raw_in(curtab, name);
	const char* expected = sa_expected(name);
	char* str = NULL;

	if (raw == NULL || expected == NULL) {
		snprintf(errbuf, ERR_BUF_SIZE, "Invalid parameter value for `%s` in `%s` section.\n",
				name, section);
		return;
	}

	bool is_str = toml_rtos(raw, &str) == 0;

	snprintf(errbuf, ERR_BUF_SIZE, "invalid value \"%s\" for %s in the [%s] config section, expected %s\n",
			is_str ? str : raw, name, section, expected);
	free(str);
}

static bool
config_secret_agent(toml_table_t* conftab, asql_config* c, const char* instance, char errbuf[])
{
	// Defaults to "secret-agent" section, replaced by the instance section if it exists.
	char section[256] = {"secret-agent"};
	toml_table_t* curtab = toml_table_in(conftab, section);

	if (instance) {
		char instance_section[256];
		snprintf(instance_section, sizeof(instance_section), "secret-agent_%s", instance);

		if (toml_table_in(conftab, instance_section)) {
			curtab = toml_table_in(conftab, instance_section);
			strcpy(section, instance_section);
		}
	}

	if (! curtab) {
		return true;
	}

	char* address = NULL;
	char* port = NULL;
	char* ca_file = NULL;
	char* cafile = NULL;
	const char* name;
	const char* address_name = NULL;
	const char* port_name = NULL;
	bool status = true;

	for (int i = 0; status && 0 != (name = toml_key_in(curtab, i)); i++) {

		if (! strcasecmp("sa-address", name)) {
			status = config_str(curtab, name, &address);
			address_name = name;

		} else if (! strcasecmp("sa-port", name)) {
			status = config_sa_port(curtab, name, &port);
			port_name = name;

		} else if (! strcasecmp("sa-timeout", name)) {
			status = config_sa_timeout(curtab, name, &c->base.sa.timeout_ms);

		} else if (! strcasecmp("sa-ca-file", name)) {
			status = config_str(curtab, name, &ca_file) && ca_file[0] != '\0';

		} else if (! strcasecmp("sa-cafile", name)) {
			status = config_str(curtab, name, &cafile) && cafile[0] != '\0';

		} else {
			snprintf(errbuf, ERR_BUF_SIZE, "Unknown parameter `%s` in `%s` section.\n", name,
					section);
			free(address);
			free(port);
			free(ca_file);
			free(cafile);
			return false;
		}

		if (! status) {
			config_sa_value_error(curtab, name, section, errbuf);
		}
	}

	if (status) {
		const char* bad = sa_apply(&c->base.sa, address, port);

		if (bad) {
			config_sa_value_error(curtab, strcmp(bad, "sa-port") == 0 ? port_name : address_name,
					section, errbuf);
			status = false;
		}
	}

	if (status && (ca_file || cafile)) {
		char opt[512];
		snprintf(opt, sizeof(opt), "%s in the [%s] config section", ca_file ? "sa-ca-file" : "sa-cafile",
				section);
		sa_set_cafile(&c->base.sa, ca_file ? ca_file : cafile, opt);
	}

	free(address);
	free(port);
	free(ca_file);
	free(cafile);
	return status;
}

// A file skipped in an include directory, one that can't be read or isn't a regular file, or a directory in it that
// can't be opened, may have held Secret Agent settings. Then a "secrets:" password isn't fetched: it could go to
// another agent, or without TLS.
static void
config_skipped(asql_config* c, const char* path, const char* reason)
{
	if (reason) {
		fprintf(stderr, "Skipped config file %s: %s\n", path, reason);
	}
	else {
		fprintf(stderr, "Skipped config file %s\n", path);
	}

	c->base.files_skipped = true;

	// The flag, not the copy of the path, refuses secrets, so it holds when strdup() fails.
	if (! c->base.sa.skipped) {
		c->base.sa.skipped_file = strdup(path);
	}
	c->base.sa.skipped = true;
}

// The directories include walks have read in this run, so a link loop, or a directory included again from a file
// in it, is read once.
typedef struct dir_id_s {
	dev_t dev;
	ino_t ino;
} dir_id;

static dir_id* s_walked_dirs = NULL;
static size_t s_walked_count = 0;
static size_t s_walked_cap = 0;

// Config files opened in this run. Includes multiply them, so a run stops past this many.
#define CONF_FILES_MAX 1000
static uint32_t s_files_opened = 0;

// False if it was walked already. On out of memory, *added is false.
static bool
dir_first_walk(const struct stat* st, bool* added)
{
	*added = false;

	for (size_t i = 0; i < s_walked_count; i++) {
		if (s_walked_dirs[i].dev == st->st_dev && s_walked_dirs[i].ino == st->st_ino) {
			return false;
		}
	}

	if (s_walked_count == s_walked_cap) {
		size_t cap = s_walked_cap ? s_walked_cap * 2 : 16;
		dir_id* dirs = realloc(s_walked_dirs, cap * sizeof(dir_id));

		if (dirs == NULL) {
			return true;
		}

		s_walked_dirs = dirs;
		s_walked_cap = cap;
	}

	s_walked_dirs[s_walked_count].dev = st->st_dev;
	s_walked_dirs[s_walked_count].ino = st->st_ino;
	s_walked_count++;
	*added = true;
	return true;
}

static void
dir_walks_free(void)
{
	free(s_walked_dirs);
	s_walked_dirs = NULL;
	s_walked_count = 0;
	s_walked_cap = 0;
	s_files_opened = 0;
}

// A device that reads as empty, such as a link a Kubernetes mount uses to turn a file off.
static bool
is_dev_null(const struct stat* st)
{
	struct stat null_st;
	return S_ISCHR(st->st_mode) && stat("/dev/null", &null_st) == 0 && st->st_rdev == null_st.st_rdev;
}

// An entry of an include directory, with what stat() said of it.
typedef struct dir_entry_s {
	char* path;
	const char* name; // in path
	struct stat st;
	int err; // from lstat(), or from stat() through a link; 0 if both worked
} dir_entry;

// Compares two entries of a directory as asadm sorts the files it reads, by their paths, byte by byte: a directory
// compares as its name and a "/", so the files in it sort where their paths do ("a.conf" before "a/x.conf"). Names
// in a directory differ and hold no "/", so two entries never compare equal.
static int
dir_entry_cmp(const void* a, const void* b)
{
	const dir_entry* x = a;
	const dir_entry* y = b;
	const unsigned char* p = (const unsigned char*)x->name;
	const unsigned char* q = (const unsigned char*)y->name;

	while (*p != 0 && *p == *q) {
		p++;
		q++;
	}

	int cx = *p != 0 ? *p : (x->err == 0 && S_ISDIR(x->st.st_mode) ? '/' : 0);
	int cy = *q != 0 ? *q : (y->err == 0 && S_ISDIR(y->st.st_mode) ? '/' : 0);
	return (cx > cy) - (cx < cy);
}

static void
dir_entries_free(dir_entry* entries, size_t count)
{
	for (size_t i = 0; i < count; i++) {
		free(entries[i].path);
	}
	free(entries);
}

// A name in an include directory that an editor or a package manager leaves, which isn't read, nor counted as a
// skip. Vim's swap file (".tls.conf.swp", then ".swo", ".swn", ...) has the edited file's mode and NUL bytes, so
// aql stopped while the file was open. A backup ("tls.conf~") or a package's copy ("tls.conf.rpmsave") sorts after
// its file, so the old settings won. Emacs leaves ".#tls.conf" and "#tls.conf#" (TOOLS-4794). Any other hidden
// name, such as ".mysecret.conf" or Kubernetes' "..data", is read.
static bool
config_leftover(const char* name)
{
	static const char* const suffixes[] = {
		"~", ".rpmsave", ".rpmnew", ".rpmorig", ".dpkg-old", ".dpkg-new", ".dpkg-dist"
	};

	size_t len = strlen(name);

	// Vim: a hidden name ending in ".sw" and a letter.
	if (name[0] == '.' && len > 4 && strncmp(name + len - 4, ".sw", 3) == 0 &&
			isalpha((unsigned char)name[len - 1])) {
		return true;
	}

	// Emacs: a lock file and an auto-save file.
	if (strncmp(name, ".#", 2) == 0 || (len >= 2 && name[0] == '#' && name[len - 1] == '#')) {
		return true;
	}

	for (size_t i = 0; i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
		size_t slen = strlen(suffixes[i]);

		if (len >= slen && strcmp(name + len - slen, suffixes[i]) == 0) {
			return true;
		}
	}
	return false;
}

// The entries of a directory, without "." and ".." and leftovers (config_leftover()), and stat()ed: a link is
// followed, to a file or to a directory, as in a Kubernetes ConfigMap mount ("..data -> ..<timestamp>"). Returns false, with *err set, on a read error
// (errno), on more than CONF_FILES_MAX entries (E2BIG) or out of memory (ENOMEM).
static bool
dir_entries_read(DIR* dp, const char* dirname, dir_entry** out, size_t* out_count, int* err)
{
	dir_entry* entries = NULL;
	size_t count = 0;
	size_t cap = 0;
	struct dirent* entry;

	// readdir() returns NULL at the end and on an error, which only errno tells apart. The loop's continues skip
	// anything at the end of its body, so errno is reset in its condition.
	while ((errno = 0, (entry = readdir(dp)) != NULL)) {
		if (strcmp(".", entry->d_name) == 0 || strcmp("..", entry->d_name) == 0 ||
				config_leftover(entry->d_name)) {
			continue;
		}

		if (count == CONF_FILES_MAX) {
			dir_entries_free(entries, count);
			*err = E2BIG;
			return false;
		}

		if (count == cap) {
			size_t new_cap = cap ? cap * 2 : 16;
			dir_entry* grown = realloc(entries, new_cap * sizeof(dir_entry));

			if (grown == NULL) {
				dir_entries_free(entries, count);
				*err = ENOMEM;
				return false;
			}

			entries = grown;
			cap = new_cap;
		}

		size_t len = strlen(dirname) + 1 + strlen(entry->d_name) + 1;
		char* path = malloc(len);

		if (path == NULL) {
			dir_entries_free(entries, count);
			*err = ENOMEM;
			return false;
		}

		snprintf(path, len, "%s/%s", dirname, entry->d_name);

		dir_entry* e = &entries[count++];
		e->path = path;
		e->name = path + strlen(dirname) + 1;
		e->err = 0;

		if (lstat(path, &e->st) != 0 || (S_ISLNK(e->st.st_mode) && stat(path, &e->st) != 0)) {
			e->err = errno;
		}
	}

	if (errno != 0) {
		*err = errno;
		dir_entries_free(entries, count);
		return false;
	}

	*out = entries;
	*out_count = count;
	return true;
}

// named is true for the directory an [include] names, and false for a directory found in one, whose failure is a
// skip: a root-only lost+found, or a Kubernetes "..<timestamp>" directory replaced while it's read. Its entries
// are read in the order asadm reads them, sorted by path, so the last file to set a key is the same on every
// machine. readdir() order is the file system's: "90-local.conf" came before "10-defaults.conf" on APFS, so the
// defaults won (TOOLS-4794).
static bool
config_from_dir(asql_config* c, const char* instance, const char* dirname, int level, bool named)
{
	DIR* dp;

	if ((dp = opendir(dirname)) == NULL) {
		fprintf(stderr, "Failed to open directory %s: %s\n", dirname, strerror(errno));

		if (named) {
			c->base.sa.load_stopped = true;
		}
		return false;
	}

	struct stat dir_st;
	bool added;

	if (fstat(dirfd(dp), &dir_st) != 0) {
		fprintf(stderr, "Failed to read directory %s: %s\n", dirname, strerror(errno));
		closedir(dp);

		if (named) {
			c->base.sa.load_stopped = true;
		}
		return false;
	}

	if (! dir_first_walk(&dir_st, &added)) {
		closedir(dp);
		return true;
	}

	if (! added) {
		closedir(dp);
		config_skipped(c, dirname, "out of memory");
		return true;
	}

	dir_entry* entries = NULL;
	size_t count = 0;
	int read_err = 0;
	bool listed = dir_entries_read(dp, dirname, &entries, &count, &read_err);
	closedir(dp);

	if (! listed) {
		if (read_err == E2BIG) {
			fprintf(stderr, "Error: more than %d config files, through includes\n", CONF_FILES_MAX);
			c->base.sa.load_stopped = true;
			return false;
		}

		if (read_err == ENOMEM) {
			config_skipped(c, dirname, "out of memory");
			return true;
		}

		// None of its files is read, rather than those before the error.
		fprintf(stderr, "Failed to read directory %s: %s\n", dirname, strerror(read_err));

		if (named) {
			c->base.sa.load_stopped = true;
		}
		return false;
	}

	qsort(entries, count, sizeof(dir_entry), dir_entry_cmp);

	for (size_t i = 0; i < count; i++) {
		const char* path = entries[i].path;
		const struct stat* st = &entries[i].st;

		if (entries[i].err != 0) {
			config_skipped(c, path, strerror(entries[i].err));
			continue;
		}

		bool loaded = true;

		// A directory is read once, so a link loop ends.
		if (S_ISDIR(st->st_mode)) {
			loaded = config_from_dir(c, instance, path, level, false);
		} else if (S_ISREG(st->st_mode)) {
			loaded = config_from_file(c, instance, path, level, CONF_IN_DIR);
		} else if (! is_dev_null(st)) {
			// A FIFO, socket or device isn't read, and may have been meant to hold settings.
			config_skipped(c, path, "not a regular file");
		}

		if (! loaded) {
			if (c->base.sa.load_stopped) {
				dir_entries_free(entries, count);
				return false;
			}

			// A directory in it that can't be opened or read is skipped.
			config_skipped(c, path, NULL);
		}
	}

	dir_entries_free(entries, count);
	return true;
}

static bool
config_include(toml_table_t* conftab, asql_config* c, const char* instance, int level)
{
	if (level > 3) {
		fprintf(stderr, "include max recursion level %d\n", level);
		return false;
	}

	// Get include section
	toml_table_t* curtab = toml_table_in(conftab, "include");
	if (! curtab) {
		return true;
	}

	const char* name;
	for (int i = 0; 0 != (name = toml_key_in(curtab, i)); i++) {

		bool status;

		if (! strcasecmp("file", name)) {
			char* fname = NULL;
			status = config_str(curtab, name, &fname);

			if (status) {
				if (! config_from_file(c, instance, fname, level + 1, CONF_NAMED)) {
					free(fname);
					return false;
				}
				free(fname);
			}

		} else if (! strcasecmp("directory", name)) {
			char* dirname = NULL;
			status = config_str(curtab, name, &dirname);
			if (status) {
				if (! config_from_dir(c, instance, dirname, level + 1, true)) {
					free(dirname);
					return false;
				}
				free(dirname);
			}

		} else {
			fprintf(stderr, "Unknown parameter `%s` in `include` section.\n", name);
			return false;
		}

		if (! status) {
			fprintf(stderr, "Invalid parameter value for `%s` in `include` section.\n",
					name);
			return false;
		}
	}
	return true;
}

// Reports a config file that can't be opened, and returns whether aql goes on without it. A default file needn't
// exist. One that exists but can't be read is a skip, as a file in an include directory that can't be read is, so
// that a /etc/aerospike/astools.conf only root can read doesn't stop other users, but refuses secrets: passwords
// and stops aql with fail-on-skipped: it may have held the Secret Agent's or the cluster's TLS settings. A file
// that was named must be read: it may set the cluster, the user or the Secret Agent's CA file. That holds for a
// file an [include] names inside an include directory too.
static bool
config_open_failed(asql_config* c, const char* fname, conf_file_kind kind, int err)
{
	switch (kind) {
		case CONF_DEFAULT:
			if (err != ENOENT) {
				config_skipped(c, fname, strerror(err));
			}
			return true;

		case CONF_IN_DIR:
			config_skipped(c, fname, strerror(err));
			return true;

		default:
			fprintf(stderr, "Error: cannot read config file %s: %s\n", fname, strerror(err));
			c->base.sa.load_stopped = true;
			return false;
	}
}

// A file that can be read must load whole, or aql stops: one in an include directory too, which was skipped, so
// that aql went on without what it held, such as the TLS settings (TOOLS-4794).
static bool
config_from_file(asql_config* c, const char* instance, const char* fname, int level, conf_file_kind kind)
{
	if (++s_files_opened > CONF_FILES_MAX) {
		fprintf(stderr, "Error: more than %d config files, through includes\n", CONF_FILES_MAX);
		c->base.sa.load_stopped = true;
		return false;
	}

	FILE* fp = fopen(fname, "r");

	if (! fp) {
		return config_open_failed(c, fname, kind, errno);
	}

	// The file may hold a password, and stdio's own buffer would keep its text after fclose(): this one is
	// wiped.
	char iobuf[4096];
	setvbuf(fp, iobuf, _IOFBF, sizeof(iobuf));

	char errbuf[ERR_BUF_SIZE] = {""};
	toml_table_t* conftab = toml_parse_file(fp, errbuf, ERR_BUF_SIZE);
	bool status = false;

	fclose(fp);
	wipe(iobuf, sizeof(iobuf));

	// errbuf says why a file didn't parse.
	if (conftab) {
		status = config_secret_agent(conftab, c, instance, errbuf) && config_cluster(conftab, c, instance, errbuf) &&
				config_aql(conftab, c, instance, errbuf) && config_include(conftab, c, instance, level);
	}

	toml_free(conftab);

	if (! status) {
		if (kind == CONF_IN_DIR) {
			c->base.sa.load_stopped = true;
		}

		// With no message, the error was printed where it was found, such as in an included file.
		if (errbuf[0]) {
			fprintf(stderr, "Parse error `%s` in file [%d:%s]\n", errbuf, level, fname);
		}
		else {
			fprintf(stderr, "Error in config file [%d:%s]\n", level, fname);
		}
	}
	return status;
}

static void
config_default(asql_config* c, const char* instance)
{
	// Do not default to any host if instance is
	// specified
	if (! instance) {
		c->base.host = strdup("127.0.0.1");
	}
	c->base.port = 3000;
	c->base.auth_mode = NULL;

	// Non dynamically configuration option
	// -1 is to set it to default
	c->base.threadpoolsize = -1;
	c->base.user = NULL;
	c->base.password = strdup(DEFAULTPASSWORD);

	memset(&c->base.tls, 0, sizeof(as_config_tls));

	c->base.sa.host = strdup(SA_DEFAULT_HOST);
	c->base.sa.port = strdup(SA_DEFAULT_PORT);
	c->base.sa.timeout_ms = SA_DEFAULT_TIMEOUT_MS;
	c->base.sa.cafile = NULL;
	c->base.sa.cafile_opt = NULL;
	c->base.sa.load_stopped = false;
	c->base.sa.skipped = false;
	c->base.sa.skipped_file = NULL;
}

// Sets path to ~/.aerospike/astools.conf, or to "" without HOME: printf would turn a NULL HOME into "(null)", a
// path in the current directory. False if HOME is too long, rather than read a path cut short.
static bool
user_config_path(char* path, size_t size)
{
	const char* home = getenv("HOME");

	path[0] = 0;

	if (! home || home[0] == 0) {
		return true;
	}

	int len = snprintf(path, size, "%s/%s", home, ASQL_CONFIG_FILE);

	if (len < 0 || (size_t)len >= size) {
		fprintf(stderr, "HOME is too long\n");
		path[0] = 0;
		return false;
	}

	return true;
}

static bool
config_from_files(asql_config* c, const char* instance,
		const char* cmd_config_fname)
{
	// Load /etc/aerospike/astools.conf
	if (! config_from_file(c, instance, "/etc/aerospike/astools.conf", 0, CONF_DEFAULT)) {
		return false;
	}

	// Load $HOME/.aerospike/astools.conf
	char user_config_fname[PATH_MAX];

	if (! user_config_path(user_config_fname, sizeof(user_config_fname))) {
		return false;
	}

	if (user_config_fname[0] && ! config_from_file(c, instance, user_config_fname, 0, CONF_DEFAULT)) {
		return false;
	}

	// Load user passed conf file
	if (cmd_config_fname) {
		if (! config_from_file(c, instance, cmd_config_fname, 0, CONF_NAMED)) {
			return false;
		}
	}
	return true;
}

// An option's value, replacing in. Out of memory stops aql, rather than leave the option unset.
static char*
safe_strdup(char* in, char* val)
{
	char* copy = strdup(val);

	if (copy == NULL) {
		fprintf(stderr, "out of memory\n");
		exit(255);
	}

	// The value it replaces may be a password.
	password_free(in);
	return copy;
}

// False unless the whole string is a decimal integer from min to max. Unlike atoi(), it refuses "abc" instead of
// reading 0, and refuses a number beyond an int instead of wrapping it around.
static bool
parse_int(const char* str, long min, long max, int* val)
{
	char* end;
	errno = 0;
	long v = strtol(str, &end, 10);

	if (end == str || *end != 0 || errno != 0 || v < min || v > max) {
		return false;
	}

	*val = (int)v;
	return true;
}

// A command-line number, refused with an error that names the option.
static bool
option_int(const char* opt, const char* str, long min, long max, int* val)
{
	if (parse_int(str, min, max, val)) {
		return true;
	}

	fprintf(stderr, "%s: invalid value \"%s\", expected an integer from %ld to %ld\n", opt, str, min, max);
	return false;
}

static bool
sa_parse_number(const char* str, long max, long* val)
{
	if (str[0] < '0' || str[0] > '9') {
		return false;
	}

	char* end;
	errno = 0;
	long v = strtol(str, &end, 10);

	if (errno != 0 || *end != 0 || v > max) {
		return false;
	}

	*val = v;
	return true;
}

static bool
sa_parse_timeout(const char* str, int* timeout_ms)
{
	long val;

	if (! sa_parse_number(str, INT_MAX, &val) || val == 0) {
		return false;
	}

	*timeout_ms = (int)val;
	return true;
}

static const char*
sa_expected(const char* name)
{
	if (! strcasecmp("sa-address", name)) {
		return SA_ADDRESS_EXPECTED;
	}

	if (! strcasecmp("sa-port", name)) {
		return SA_PORT_EXPECTED;
	}

	if (! strcasecmp("sa-timeout", name)) {
		return SA_TIMEOUT_EXPECTED;
	}

	if (! strcasecmp("sa-ca-file", name) || ! strcasecmp("sa-cafile", name)) {
		return SA_CA_FILE_EXPECTED;
	}

	return NULL;
}

static bool
sa_parse_port(const char* str, char** port)
{
	long val;

	if (! sa_parse_number(str, 65535, &val) || val == 0) {
		return false;
	}

	char buf[24];
	snprintf(buf, sizeof(buf), "%ld", val);
	*port = strdup(buf);
	return *port != NULL;
}

// The zone ("fe80::1%lo0") is checked by the resolver later; glibc's inet_pton rejects it.
static bool
sa_is_ipv6(const char* host, size_t len)
{
	const char* zone = memchr(host, '%', len);
	size_t addr_len = zone != NULL ? (size_t)(zone - host) : len;
	char buf[INET6_ADDRSTRLEN];
	struct in6_addr ipv6;

	if (addr_len >= sizeof(buf) || (zone != NULL && addr_len + 1 == len)) {
		return false;
	}

	memcpy(buf, host, addr_len);
	buf[addr_len] = 0;
	return inet_pton(AF_INET6, buf, &ipv6) == 1;
}

// A bracketed host or one with a colon must be IPv6; unbracketed, a single colon separates the port.
static bool
sa_parse_address(const char* address, char** host, char** port)
{
	bool bracketed = address[0] == '[';
	const char* start = address;
	const char* end;
	const char* port_str = NULL;

	if (bracketed) {
		start = address + 1;
		end = strchr(start, ']');

		if (end == NULL || (end[1] != 0 && end[1] != ':')) {
			return false;
		}

		if (end[1] == ':') {
			port_str = end + 2;
		}
	}
	else {
		const char* colon = strchr(address, ':');
		end = address + strlen(address);

		if (colon != NULL && strchr(colon + 1, ':') == NULL) {
			end = colon;
			port_str = colon + 1;
		}
	}

	if (end == start) {
		return false;
	}

	if ((bracketed || memchr(start, ':', end - start) != NULL) && ! sa_is_ipv6(start, end - start)) {
		return false;
	}

	if (port_str != NULL && ! sa_parse_port(port_str, port)) {
		return false;
	}

	*host = strndup(start, end - start);

	// Out of memory refuses the address, rather than leave the default agent in effect.
	if (*host == NULL) {
		free(*port);
		*port = NULL;
		return false;
	}

	return true;
}

// Applies one source (a config section or the command line); its explicit port beats its address port.
static const char*
sa_apply(asql_sa_config* sa, const char* address, const char* port)
{
	char* new_host = NULL;
	char* addr_port = NULL;
	char* new_port = NULL;

	if (address && ! sa_parse_address(address, &new_host, &addr_port)) {
		return "sa-address";
	}

	if (port && ! sa_parse_port(port, &new_port)) {
		free(new_host);
		free(addr_port);
		return "sa-port";
	}

	if (new_host) {
		free(sa->host);
		sa->host = new_host;
	}

	if (new_port) {
		free(addr_port);
	}
	else {
		new_port = addr_port;
	}

	if (new_port) {
		free(sa->port);
		sa->port = new_port;
	}

	return NULL;
}

// Out of memory stops aql: without the CA file, the password would go to the agent without TLS.
static void
sa_set_cafile(asql_sa_config* sa, const char* path, const char* opt)
{
	free(sa->cafile);
	free(sa->cafile_opt);
	sa->cafile = strdup(path);
	sa->cafile_opt = strdup(opt);

	if (sa->cafile == NULL || sa->cafile_opt == NULL) {
		fprintf(stderr, "out of memory\n");
		exit(255);
	}
}

#if 0
// DEBUG
static void
print_base_config(asql_config* c)
{
	asql_base_config* base = &c->base;
	fprintf(stderr, "host:%s\n", base->host ? base->host : " ");
	fprintf(stderr, "port:%d\n", base->port);
	fprintf(stderr, "host:%s\n", base->user ? base->user : " ");
	fprintf(stderr, "password:%s\n", base->password ? base->password : " ");

	as_config_tls* tls = &base->tls;

	fprintf(stderr, "tls-enable:%s\n", tls->enable ? "true" : "false");
	fprintf(stderr, "tls-cafile:%s\n", tls->cafile ? tls->cafile : " ");
	fprintf(stderr, "tls-capath:%s\n", tls->capath ? tls->capath : " ");
	fprintf(stderr, "tls-protocols:%s\n", tls->protocols ? tls->protocols : " ");
	fprintf(stderr, "tls-cipher-suite:%s\n", tls->cipher_suite ? tls->cipher_suite : " ");
	fprintf(stderr, "tls-crl-check:%s\n", tls->crl_check ? "true" : "false");
	fprintf(stderr, "tls-crl-checkall:%s\n", tls->crl_check_all ? "true" : "false");
	fprintf(stderr, "tls-cert-blacklist:%s\n", tls->cert_blacklist ? tls->cert_blacklist : " ");
	fprintf(stderr, "tls-certfile:%s\n", tls->certfile ? tls->certfile : " ");
	fprintf(stderr, "tls-keyfile:%s\n", tls->keyfile ? tls->keyfile : " ");
	fprintf(stderr, "tls-keyfile-password:%s\n", tls->keyfile_pw ? tls->keyfile_pw : " ");
}
#endif
