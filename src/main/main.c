// Copyright 2015 Aerospike
// SPDX-License-Identifier: Apache-2.0

//==========================================================
// Includes.
//

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <string.h>
#include <termios.h>
#include <unistd.h>

#include <readline/readline.h>
#include <readline/history.h>

#include <aerospike/as_log_macros.h>
#include <aerospike/as_scan.h>
#include <aerospike/version.h>
#include <citrusleaf/cf_b64.h>

#include <sa_client.h>

#include "asql.h"
#include "asql_conf.h"
#include "asql_print.h"

#include "renderer/table.h"
#include "renderer/json_renderer.h"
#include "renderer/no_renderer.h"
#include "renderer/raw_renderer.h"


//==========================================================
// Typedefs & constants.
//

#define ASQL_HISTORY_FILE ".aql_history"
#define ASQL_HISTORY_MAXLINES 1000
#define TLS_KEYFILE_PASSWORD_MAX_LEN 1024
// A larger file isn't a CA file, and could be /dev/zero.
#define SA_CA_FILE_MAX (1024 * 1024)
// The longest user agent the server takes: 84 characters in base64, of the 87 that fit its buffer.
#define USER_AGENT_MAX_LEN 63
#define PASSWORD_WHITESPACE " \t\n\v\f\r"

typedef struct sa_log_format_s {
	const char* fmt;
	bool errno_arg;
} sa_log_format;

// Secret agent client log lines whose arguments are safe to print; checked by test/secret_agent_test.py.
static const sa_log_format SA_LOG_ALLOW[] = {
	{"ERR: failed to lookup address: %s", false},
	{"ERR: connect failed, errno: %d", true},
	{"ERR: response: %.*s", false},
	{"ERR: SSL_connect failed: %s", false},
	{"ERR: SSL_connect I/O error: %s", false},
	{"ERR: SSL_connect certificate verify failed: %s (%ld)", false},
	{"ERR: unable to set TLS peer name: %s", false}
};


//=========================================================
// Globals.
//

char* g_prompt = "aql> ";
static aerospike s_aerospike;
static volatile sig_atomic_t s_password_signal = 0;
bool g_inprogress = false;
asql_config* g_config = NULL;
aerospike* g_aerospike = &s_aerospike;
renderer* g_renderer = &table_renderer;

// The client name in the C client's user agent. Defined in the C client, but not declared in any header file.
extern char* aerospike_client_language;


//=========================================================
// Forward Declarations.
//

static void do_single(asql_config* c, char* cmd);
static void do_prompt(asql_config* c);
static void read_cmd_history(void);
static void write_cmd_history(void);

static bool asql_init(asql_config* c);
static bool asql_init_failed(asql_config* c, as_config* config);
static void asql_shutdown(asql_config* c);
static void sig_hdlr(int sig_num);
static void sig_hdlr_init();
static bool client_log_cb(as_log_level level, const char* func, const char* file, uint32_t line, const char* fmt, ...);

static bool password_has_source(const char* value);
static bool password_literal_fits(const char* opt, const char* pw, size_t max_len);
static void password_on_signal(int sig);
static int password_read_byte(char* c, int* read_errno);
static char* password_prompt(const char* opt, const char* prompt, size_t max_len, bool* cut_off);
static void password_trim(char* pw);
static bool read_password(const asql_sa_config* sa, const char* opt, char** ptr, size_t max_len, bool first_line);
static void add_tls_host(asql_config* c, as_config* config);
static void set_user_agent(as_config* config);
static bool validate_lua_userpath(void* in);

//=========================================================
// Inline and Macros.
//

#define ASQL_SET_OPTION_BOOL(var, name, help, val) {ASQL_SET_OPTION_TYPE_BOOL, offsetof(struct asql_config, var), name, help, .default_value=val}
#define ASQL_SET_OPTION_INT(var, name, help, val, lo, hi) {ASQL_SET_OPTION_TYPE_INT, offsetof(struct asql_config, var), name, help, .default_value=val, .min=lo, .max=hi}
#define ASQL_SET_OPTION_ENUM(var, name, map, val) {ASQL_SET_OPTION_TYPE_ENUM, offsetof(struct asql_config, var), name, .enum_map=map, .default_value=val}
#define ASQL_SET_OPTION_STRING(var, name, help, val, fn) {ASQL_SET_OPTION_TYPE_STRING, offsetof(struct asql_config, var), name, help, .default_string=strdup(val), .validate=fn}


//=========================================================
// Main.
//


int
main(int argc, char** argv)
{
	map_enum_string output_t_map[] = {
		{TABLE, "TABLE"},
		{JSON, "JSON"},
		{MUTE, "MUTE"},
		{RAW, "RAW"},
		{0, NULL}
	};

	asql_set_option asql_set_option_table[] = {
		// General set options, also available at command line.
		ASQL_SET_OPTION_BOOL(base.echo, "ECHO", NULL, false),
		ASQL_SET_OPTION_BOOL(base.verbose, "VERBOSE", NULL, false),
		// C client thread pool size (negative value means use the default.)
		ASQL_SET_OPTION_ENUM(base.outputmode, "OUTPUT", output_t_map, TABLE),
		ASQL_SET_OPTION_BOOL(base.outputtypes, "OUTPUT_TYPES",	NULL, true),
		// Table and raw output cut a blob short at a terminal, a pseudo-terminal such as ssh -t's included, and
		// show it whole to a script or pipe.
		ASQL_SET_OPTION_INT(base.blob_limit, "BLOB_LIMIT",
				"bytes of a blob or of a vector's values to show, 0 shows them all; 32 at a terminal, otherwise 0",
				isatty(STDOUT_FILENO) ? 32 : 0, 0, INT_MAX),
		// The C client keeps a timeout in a uint32, so a negative one would be a 49-day deadline.
		ASQL_SET_OPTION_INT(base.timeout_ms, "TIMEOUT", "time in ms", 1000, 0, INT_MAX),
		// -1, or any negative value, is the C client's default.
		ASQL_SET_OPTION_INT(base.socket_timeout_ms, "SOCKET_TIMEOUT", "time in ms", -1, INT_MIN, INT_MAX),
		ASQL_SET_OPTION_STRING(base.lua_userpath, "LUA_USERPATH", "<path>", "/opt/aerospike/usr/udf/lua",
				validate_lua_userpath),

		// Operation specific set options, not available at command line.
		// -1 never expires, -2 keeps the record's TTL and -3 takes the write policy's default TTL. The C client keeps the
		// TTL in a uint32, so any other negative value would be a TTL of over 136 years.
		ASQL_SET_OPTION_INT(record_ttl_sec, "RECORD_TTL", "time in sec", 0, -3, INT_MAX),
		ASQL_SET_OPTION_BOOL(record_print_metadata, "RECORD_PRINT_METADATA", "prints record metadata", false),
		ASQL_SET_OPTION_BOOL(key_send, "KEY_SEND", NULL, true),
		ASQL_SET_OPTION_BOOL(durable_delete, "DURABLE_DELETE", NULL, false),
		ASQL_SET_OPTION_INT(scan_records_per_second, "SCAN_RECORDS_PER_SECOND", "Limit returned records per second (rps) rate for each server", 0,
				0, INT_MAX),
		ASQL_SET_OPTION_BOOL(no_bins, "NO_BINS", "No bins as part of scan and query result", false),

		{.offset=-1}
	};
	
	asql_config conf;

	// INIT Base Config
	memset(&conf.base, 0, sizeof(asql_base_config));
	
	option_init(&conf, asql_set_option_table);

	// Overlay command line over conf loaded from file
	char* fname = NULL;
	char* cmd = NULL;
	bool print_only = false;

	if (! config_init(&conf, argc, argv, &cmd, &fname, &print_only)) {
		option_free(asql_set_option_table);
		config_free(&conf);
		return -1;
	}

	if (print_only) {
		// Already displayed required information like help and version
		option_free(asql_set_option_table);
		config_free(&conf);
		return 0;
	}

	g_config = &conf;
	
	if (! asql_init(g_config)) {
		option_free(asql_set_option_table);
		config_free(&conf);
		return -1;
	}

	int rv = 0;

	if (cmd) {
		do_single(g_config, cmd);
	}
	else if (fname) {
		if (! parse_and_run_file(g_config, fname)) {
			rv = -1;
		}
	}
	else {
		print_version();
		read_cmd_history();
		do_prompt(g_config);
	}

	option_free(asql_set_option_table);
	config_free(&conf);

	asql_shutdown(g_config);
	return rv;
}


//=========================================================
// Local API.
//

// Sets path to ~/.aql_history. False without HOME, since printf would turn a NULL HOME into "(null)", a path in
// the current directory, or if HOME is too long, rather than write to a path cut short.
static bool
history_path(char* path, size_t size)
{
	const char* home = getenv("HOME");

	if (! home || home[0] == 0) {
		return false;
	}

	int len = snprintf(path, size, "%s/%s", home, ASQL_HISTORY_FILE);
	return len >= 0 && (size_t)len < size;
}

// Only a session at the prompt reads and writes the history. A -c or -f run, or a signal before the prompt,
// leaves the file as it is: rewriting it from an empty history would shorten it.
static bool s_history_read = false;

static void
write_cmd_history()
{
	char hist_fname[PATH_MAX];

	if (! s_history_read || ! history_path(hist_fname, sizeof(hist_fname))) {
		return;
	}

	int ret = write_history(hist_fname);
	if (ret) {
		as_log_info("History Not logged Error : %d", ret)
	}
}

static void
read_cmd_history()
{
	char hist_fname[PATH_MAX];

	if (! history_path(hist_fname, sizeof(hist_fname))) {
		return;
	}

	history_truncate_file(hist_fname, ASQL_HISTORY_MAXLINES);
	read_history(hist_fname);
	s_history_read = true;
}

static void
do_single(asql_config* c, char* cmd)
{
	c->base.echo = true;
	parse_and_run_colon_delim(c, cmd);
}

static void
do_prompt(asql_config* c)
{
	bool next = true;

	while (next) {

		char* cmd = readline(g_prompt);

		if (!cmd) {
			break;
		}

		g_inprogress = true;

		add_history(cmd);

		if (!parse_and_run_colon_delim(c, (char* )cmd)) {
			free(cmd);
			break;
		}
		g_inprogress = false;

		free(cmd);
	}
}

bool
asql_init(asql_config* c)
{
	sig_hdlr_init();

	as_config config;
	as_config_init(&config);

	// With --instance, no host is set unless its cluster section sets one.
	if (! c->base.host) {
		fprintf(stderr, "Error -1: Not able to connect to any cluster: no host is set\n");
		return asql_init_failed(c, &config);
	}


	if (! as_config_add_hosts(&config, c->base.host, c->base.port)) {
		printf("Invalid host(s) %s\n", c->base.host);
		return asql_init_failed(c, &config);
	}

	if (c->base.tls_name) {
		add_tls_host(c, &config);
	}


	bool pki = c->base.auth_mode && strcasecmp(c->base.auth_mode, "PKI") == 0;
	const char* password_opt = c->base.password_from_config ?
			"password in config file" : "--password";

	// PKI logs in with the client certificate. It sends no user and no password, and the client refuses a
	// password with it, so neither is asked for or given to the client.
	if (pki) {
		password_free(c->base.password);
		c->base.password = NULL;
	}
	// User name NULL means attempt to connect to 
	// insecure cluster.
	else if (c->base.user) {
		// Prompt after first screen
		if (strcmp(c->base.password, DEFAULTPASSWORD) == 0) {
			free(c->base.password);
			c->base.password = password_prompt(password_opt, "Enter Password: ", AS_PASSWORD_SIZE - 1, NULL);

			if (c->base.password == NULL ||
					! password_literal_fits(password_opt, c->base.password, AS_PASSWORD_SIZE - 1)) {
				return asql_init_failed(c, &config);
			}
		}
		else if (! read_password(&c->base.sa, password_opt, &c->base.password, AS_PASSWORD_SIZE - 1, false)) {
			return asql_init_failed(c, &config);
		}

		if (! as_config_set_user(&config, c->base.user, c->base.password)) {
			printf("Invalid password for user name `%s`\n", c->base.user);
			return asql_init_failed(c, &config);
		}

		// The client has its own copy now.
		password_free(c->base.password);
		c->base.password = NULL;
	}
	else if (password_has_source(c->base.password)) {
		fprintf(stderr, "Warning: %s: ignored because no user is set\n", password_opt);
	}

	// config_init() refused a path that doesn't fit.
	snprintf(config.lua.user_path, sizeof(config.lua.user_path), "%s", c->base.lua_userpath);
	config.conn_timeout_ms = c->base.timeout_ms;
	config.fail_if_not_connected = true;
	config.use_services_alternate = c->base.use_services_alternate;

	// (A negative value means use the C client default.)
	if (c->base.threadpoolsize >= 0) {
		config.thread_pool_size = c->base.threadpoolsize;
	}

	if (c->base.auth_mode && ! as_auth_mode_from_string(&config.auth_mode, c->base.auth_mode)) {
		fprintf(stderr, "Invalid authentication mode %s. Allowed values are INTERNAL / EXTERNAL / EXTERNAL_INSECURE / PKI\n",
				c->base.auth_mode);
		return asql_init_failed(c, &config);
	}

	if (c->base.tls.enable && c->base.tls.keyfile && c->base.tls.keyfile_pw) {
		const char* keyfile_pw_opt = c->base.tls_keyfile_pw_from_config ?
				"tls-keyfile-password in config file" : "--tls-keyfile-password";
		const asql_sa_config* sa = &c->base.sa;

		if (strcmp(c->base.tls.keyfile_pw, DEFAULTPASSWORD) == 0) {
			bool cut_off;

			free(c->base.tls.keyfile_pw);
			c->base.tls.keyfile_pw = password_prompt(keyfile_pw_opt, "Enter TLS-Keyfile Password: ",
					TLS_KEYFILE_PASSWORD_MAX_LEN, &cut_off);

			if (c->base.tls.keyfile_pw == NULL || (cut_off && ! password_literal_fits(keyfile_pw_opt,
					c->base.tls.keyfile_pw, TLS_KEYFILE_PASSWORD_MAX_LEN))) {
				return asql_init_failed(c, &config);
			}

			sa = NULL;
		}

		password_trim(c->base.tls.keyfile_pw);

		if (! read_password(sa, keyfile_pw_opt, &c->base.tls.keyfile_pw, TLS_KEYFILE_PASSWORD_MAX_LEN, true)) {
			return asql_init_failed(c, &config);
		}
	}

	// Transfer ownership of all heap allocated
	// TLS fields via shallow copy.
	memcpy(&config.tls, &c->base.tls, sizeof(as_config_tls));
	memset(&c->base.tls, 0, sizeof(as_config_tls));

	set_user_agent(&config);

	// Before aerospike_init(), whose log lines, such as about a client config file named by
	// AEROSPIKE_CLIENT_CONFIG_URL, would be dropped otherwise.
	verbose_set_log_level(c->base.verbose);

	// Set a callback for all c-sdk outputs
	// to be logged in stderr via a callback.
	as_log_set_callback(client_log_cb);

	aerospike_init(g_aerospike, &config);

	// aerospike_init() copied it.
	wipe(config.password, sizeof(config.password));

	as_error err;

	aerospike_connect(g_aerospike, &err);

	// The cluster keeps what it needs to log in again, and the TLS context has read the key, so the client's
	// copies of both passwords aren't read again.
	wipe(g_aerospike->config.password, sizeof(g_aerospike->config.password));

	if (g_aerospike->config_orig) {
		wipe(g_aerospike->config_orig->password, sizeof(g_aerospike->config_orig->password));
		g_aerospike->config_orig->tls.keyfile_pw = NULL;
	}

	char* keyfile_pw = g_aerospike->config.tls.keyfile_pw;
	g_aerospike->config.tls.keyfile_pw = NULL;
	password_free(keyfile_pw);

	if (err.code != AEROSPIKE_OK) {
		fprintf(stderr, "Error %d: %s\n", err.code, err.message);

		// The client's message names its own setting.
		if (strstr(err.message, "use_services_alternate") && c->base.use_services_alternate) {
			fprintf(stderr, "Omit --services-alternate (services-alternate in the config file) to use the "
					"nodes' access addresses.\n");
		}

		const char* client_config = getenv("AEROSPIKE_CLIENT_CONFIG_URL");

		if (client_config && client_config[0]) {
			fprintf(stderr, "The C client also read the client config file %s (AEROSPIKE_CLIENT_CONFIG_URL).\n",
					client_config);
		}
		return false;
	}

	return true;
}

// Makes the user agent that the C client sends to each node "1,aql-<version>,<user>", in place of
// "1,c-<client version>,<user>". The user is "unknown" when aql logs in with none, as with PKI, where the server
// takes the user from the certificate.
static void
set_user_agent(as_config* config)
{
	static char version[] = AQL_VERSION;

	// As in print_version(), what follows the first "-" is the build.
	version[strcspn(version, "-")] = '\0';

	aerospike_client_language = "aql";
	aerospike_client_version = version;

	// The server refuses a longer user agent, and the client would send it again on every tend.
	int prefix_len = snprintf(NULL, 0, "1,aql-%s,", version);
	int user_max = prefix_len < USER_AGENT_MAX_LEN ? USER_AGENT_MAX_LEN - prefix_len : 0;
	char app_id[USER_AGENT_MAX_LEN + 1];

	snprintf(app_id, sizeof(app_id), "%.*s", user_max, config->user[0] ? config->user : "unknown");
	as_config_set_app_id(config, app_id);
}

// Wipes what asql_init() read of a password before it fails, and frees the client config, which aerospike_init()
// hasn't taken yet.
static bool
asql_init_failed(asql_config* c, as_config* config)
{
	wipe(config->password, sizeof(config->password));
	as_config_destroy(config);
	password_free(c->base.tls.keyfile_pw);
	c->base.tls.keyfile_pw = NULL;
	return false;
}

static void
asql_shutdown(asql_config* c)
{
	write_cmd_history();

	as_error err;
	aerospike_close(g_aerospike, &err);

	if (err.code != AEROSPIKE_OK) {
		g_renderer->render_error(err.code, err.message, NULL);
		return;
	}

	aerospike_destroy(g_aerospike);
	fprintf(stdout, "\n");
}

// SET LUA_USERPATH: the C client's Lua config would cut a longer path short.
static bool
validate_lua_userpath(void* in)
{
	if (lua_userpath_fits(in)) {
		return true;
	}

	fprintf(stderr, "LUA_USERPATH: path is longer than %d bytes\n", AS_CONFIG_PATH_MAX_LEN);
	return false;
}

static void
sig_hdlr(int sig_num)
{
	if (sig_num == SIGPIPE)
		return;
	if (!g_inprogress) {
		as_log_info("Ctrl-C -- exit!")
		asql_shutdown(g_config);
		exit(-1);
	}
}

static void
sig_hdlr_init()
{
	signal(SIGINT, sig_hdlr);
	signal(SIGTERM, sig_hdlr);
	signal(SIGPIPE, sig_hdlr);
}

static bool
client_log_cb(as_log_level level, const char* func, const char* file,
                       uint32_t line, const char* fmt, ...)
{
	va_list ap;
	va_start(ap, fmt);

	// Write message all at once so messages
	// generated from multiple threads have
	// less of a chance of getting garbled.
	char fmtbuf[1024];
	time_t now = time(NULL);
	struct tm* t = localtime(&now);
	int len = sprintf(fmtbuf, "%d-%02d-%02d %02d:%02d:%02d %s ",
	                  t->tm_year + 1900, t->tm_mon + 1, t->tm_mday, t->tm_hour,
	                  t->tm_min, t->tm_sec, as_log_level_tostring(level));
	char* p = stpcpy(fmtbuf + len, fmt);
	*p++ = '\n';
	*p = 0;

	vfprintf(stderr, fmtbuf, ap);

	va_end(ap);
	return true;
}

// Frees a buffer of size bytes that held a password, wiping it first.
static void
wipe_free(char* buf, size_t size)
{
	if (buf) {
		wipe(buf, size);
		free(buf);
	}
}

static char*
password_env(const char* opt, const char* var)
{
	const char* pw = getenv(var);

	if (pw == NULL || pw[0] == 0) {
		fprintf(stderr, "%s: environment variable %s is not set or empty\n",
				opt, var);
		return NULL;
	}

	char* copy = strdup(pw);

	if (copy == NULL) {
		fprintf(stderr, "%s: out of memory reading environment variable %s\n",
				opt, var);
	}

	return copy;
}

// Reads the Secret Agent's CA file, which must be at most SA_CA_FILE_MAX bytes.
static char*
read_ca_file(const char* opt, const char* path)
{
	FILE* fh = fopen(path, "r");

	if (fh == NULL) {
		fprintf(stderr, "%s: cannot read file %s: %s\n", opt, path,
				strerror(errno));
		return NULL;
	}

	// One byte more than the limit, to see that a file is over it.
	char* buf = malloc(SA_CA_FILE_MAX + 2);

	if (buf == NULL) {
		fprintf(stderr, "%s: out of memory reading file %s\n", opt, path);
		fclose(fh);
		return NULL;
	}

	size_t len = fread(buf, 1, SA_CA_FILE_MAX + 1, fh);
	bool failed = ferror(fh) != 0;
	int err = errno;

	fclose(fh);

	if (failed) {
		fprintf(stderr, "%s: cannot read file %s: %s\n", opt, path,
				strerror(err));
		free(buf);
		return NULL;
	}

	if (len > SA_CA_FILE_MAX) {
		fprintf(stderr, "%s: CA file %s is larger than %d bytes\n", opt, path,
				SA_CA_FILE_MAX);
		free(buf);
		return NULL;
	}

	buf[len] = 0;
	return buf;
}

static char*
password_file(const char* opt, const char* path, size_t max_len, bool first_line)
{
	FILE* fh = fopen(path, "r");

	if (fh == NULL) {
		fprintf(stderr, "%s: cannot read file %s: %s\n", opt, path,
				strerror(errno));
		return NULL;
	}

	// stdio's own buffer would keep the file's text after fclose(): this one is wiped.
	char iobuf[4096];
	setvbuf(fh, iobuf, _IOFBF, sizeof(iobuf));

	// Room for a trailing \r\n and one byte more, so an over-long value is
	// caught without reading the rest of the file.
	size_t cap = max_len + 3;
	char* pw = malloc(cap + 1);

	if (pw == NULL) {
		fprintf(stderr, "%s: out of memory reading file %s\n", opt, path);
		fclose(fh);
		wipe(iobuf, sizeof(iobuf));
		return NULL;
	}

	size_t len = 0;
	int c = EOF;

	while (len < cap && (c = getc(fh)) != EOF && c != 0) {
		// --tls-keyfile-password has always used only the first line.
		if (first_line && (c == '\n' || c == '\r')) {
			break;
		}

		pw[len++] = (char)c;
	}

	int err = errno;
	bool failed = ferror(fh) != 0;

	fclose(fh);
	wipe(iobuf, sizeof(iobuf));

	if (failed) {
		fprintf(stderr, "%s: cannot read file %s: %s\n", opt, path,
				strerror(err));
		wipe_free(pw, cap + 1);
		return NULL;
	}

	if (c == 0) {
		fprintf(stderr, "%s: file %s contains a NUL byte\n", opt, path);
		wipe_free(pw, cap + 1);
		return NULL;
	}

	if (len != 0 && pw[len - 1] == '\n') {
		len--;

		if (len != 0 && pw[len - 1] == '\r') {
			len--;
		}
	}

	pw[len] = 0;

	if (len == 0) {
		fprintf(stderr, "%s: password from %sfile %s is empty\n", opt,
				first_line && c != EOF ? "first line of " : "", path);
		wipe_free(pw, cap + 1);
		return NULL;
	}

	return pw;
}

static char*
password_b64(const char* opt, const char* in, const char* what, const char* name)
{
	size_t size = strlen(in) + 1;
	char* pw = malloc(size);

	if (pw == NULL) {
		fprintf(stderr, "%s: out of memory decoding %s%s\n", opt, what, name);
		return NULL;
	}

	uint32_t len = 0;

	// Match Go's base64 decoder, which skips CR and LF.
	for (const char* p = in; *p != 0; p++) {
		if (*p != '\n' && *p != '\r') {
			pw[len++] = *p;
		}
	}

	uint32_t pw_len = 0;

	if (len != 0 && ! cf_b64_validate_and_decode_in_place((uint8_t*)pw, len, &pw_len)) {
		fprintf(stderr, "%s: invalid base64 in %s%s\n", opt, what, name);
		wipe_free(pw, size);
		return NULL;
	}

	if (memchr(pw, 0, pw_len) != NULL) {
		fprintf(stderr, "%s: %s%s decodes to a value containing a NUL byte\n",
				opt, what, name);
		wipe_free(pw, size);
		return NULL;
	}

	if (pw_len != 0 && pw[pw_len - 1] == '\n') {
		pw_len--;
	}

	// The bytes past the decoded value still hold base64 text, and password_free() wipes only up to the first NUL.
	wipe(pw + pw_len, size - pw_len);

	if (pw_len == 0) {
		fprintf(stderr, "%s: password from %s%s is empty\n", opt, what, name);
		free(pw);
		return NULL;
	}

	return pw;
}

static char*
password_fit(const char* opt, char* pw, size_t max_len, const char* what, const char* name)
{
	if (strlen(pw) <= max_len) {
		return pw;
	}

	fprintf(stderr, "%s: %s%s is longer than %zu bytes\n", opt, what, name, max_len);
	password_free(pw);
	return NULL;
}

static void
sa_log_cb(const char* fmt, ...)
{
	for (size_t i = 0; i < sizeof(SA_LOG_ALLOW) / sizeof(SA_LOG_ALLOW[0]); i++) {
		if (strcmp(fmt, SA_LOG_ALLOW[i].fmt) == 0) {
			va_list ap;
			va_start(ap, fmt);
			fprintf(stderr, "secret-agent: ");
			vfprintf(stderr, fmt, ap);
			va_end(ap);

			if (SA_LOG_ALLOW[i].errno_arg) {
				va_start(ap, fmt);
				fprintf(stderr, " (%s)", strerror(va_arg(ap, int)));
				va_end(ap);
			}

			fprintf(stderr, "\n");
			return;
		}
	}

	// Any other line could echo request or response bytes: print its text up to the first '%'.
	size_t len = strcspn(fmt, "%");

	while (len != 0 && strchr(" :,-(", fmt[len - 1]) != NULL) {
		len--;
	}

	fprintf(stderr, "secret-agent: %.*s\n", (int)len, fmt);
}

static const char*
sa_err_str(sa_err err)
{
	switch (err.code) {
		case SA_FAILED_BAD_REQUEST:
			return "bad request";
		case SA_FAILED_BAD_CONFIG:
			return "bad address or port";
		case SA_FAILED_INTERNAL:
			return "connection or protocol error";
		case SA_FAILED_TIMEOUT:
			return "timed out";
		default:
			return "unknown error";
	}
}

static char*
password_secret(const asql_sa_config* sa, const char* opt, const char* path)
{
	// The agent's address or CA file may have been in that file, and without them the password could go to
	// another agent, or without TLS.
	if (sa->skipped) {
		fprintf(stderr, "%s: not asking the secret agent for %s, because config file %s was skipped\n", opt,
				path, sa->skipped_file ? sa->skipped_file : "(out of memory)");
		return NULL;
	}

	sa_cfg cfg;
	sa_cfg_init(&cfg);
	cfg.addr = sa->host;
	cfg.port = sa->port;
	cfg.timeout = sa->timeout_ms;

	if (sa->cafile) {
		if ((cfg.tls.ca_string = read_ca_file(sa->cafile_opt, sa->cafile)) == NULL) {
			return NULL;
		}

		cfg.tls.enabled = true;
	}

	sa_client client;
	sa_client_init(&client, &cfg);
	sa_set_log_function(sa_log_cb);

	uint8_t* buf = NULL;
	size_t len = 0;
	sa_err err = sa_secret_get_bytes(&client, path, &buf, &len);

	free(cfg.tls.ca_string);

	if (err.code != SA_OK) {
		fprintf(stderr, "%s: secret agent request for %s failed: %s\n", opt,
				path, sa_err_str(err));
		return NULL;
	}

	if (len == 0 || memchr(buf, 0, len) != NULL) {
		fprintf(stderr, "%s: secret agent returned %s for %s\n", opt,
				len == 0 ? "an empty value" : "a value containing a NUL byte",
				path);
		wipe_free((char*)buf, len);
		return NULL;
	}

	// A copy, since the library doesn't promise a byte past the value for the NUL.
	char* pw = malloc(len + 1);

	if (pw != NULL) {
		memcpy(pw, buf, len);
		pw[len] = 0;
	}

	wipe_free((char*)buf, len);

	if (pw == NULL) {
		fprintf(stderr, "%s: out of memory reading %s\n", opt, path);
	}

	return pw;
}

static bool
password_literal_fits(const char* opt, const char* pw, size_t max_len)
{
	if (strlen(pw) <= max_len) {
		return true;
	}

	fprintf(stderr, "%s: password is longer than %zu bytes\n", opt, max_len);
	return false;
}

static bool
password_has_source(const char* value)
{
	return strncmp(value, "env:", 4) == 0 || strncmp(value, "env-b64:", 8) == 0 ||
			strncmp(value, "b64:", 4) == 0 || strncmp(value, "file:", 5) == 0 ||
			strncmp(value, "secrets:", 8) == 0;
}

static void
password_trim(char* pw)
{
	size_t total = strlen(pw);
	size_t start = strspn(pw, PASSWORD_WHITESPACE);
	size_t len = total - start;

	while (len != 0 && strchr(PASSWORD_WHITESPACE, pw[start + len - 1]) != NULL) {
		len--;
	}

	memmove(pw, pw + start, len);

	// The bytes past the new end still hold the tail of the untrimmed password, and password_free() wipes only up
	// to the first NUL.
	wipe(pw + len, total - len);
}

static void
password_on_signal(int sig)
{
	s_password_signal = sig;
}

// 1 for a byte, 0 at the end of the input or on a signal, -1 on a read error, with *read_errno set.
static int
password_read_byte(char* c, int* read_errno)
{
	while (true) {
		ssize_t n = read(STDIN_FILENO, c, 1);

		if (n == 1) {
			return 1;
		}

		if (n < 0 && errno == EINTR && s_password_signal == 0) {
			continue;
		}

		if (n < 0 && errno != EINTR) {
			*read_errno = errno;
			return -1;
		}

		return 0;
	}
}

static char*
password_prompt(const char* opt, const char* prompt, size_t max_len, bool* cut_off)
{
	if (cut_off != NULL) {
		*cut_off = false;
	}

	int tty = open("/dev/tty", O_RDWR);

	if (tty >= 0) {
		close(tty);

		char* typed = getpass(prompt);

		if (typed == NULL) {
			fprintf(stderr, "%s: cannot read the password from the terminal: %s\n", opt, strerror(errno));
			return NULL;
		}

		char* pw = strdup(typed);

		// getpass() keeps it in a static buffer.
		wipe(typed, strlen(typed));

		if (pw == NULL) {
			fprintf(stderr, "%s: out of memory reading the terminal\n", opt);
		}

		return pw;
	}

	size_t cap = max_len + 3;
	char* pw = malloc(cap + 1);

	if (pw == NULL) {
		fprintf(stderr, "%s: out of memory reading stdin\n", opt);
		return NULL;
	}

	static const int signals[] = { SIGHUP, SIGINT, SIGQUIT, SIGTERM };
	size_t n_signals = sizeof(signals) / sizeof(signals[0]);
	struct sigaction saved_sa[sizeof(signals) / sizeof(signals[0])];
	struct termios saved_term;
	bool typed = isatty(STDIN_FILENO) != 0;
	bool guarded = typed && tcgetattr(STDIN_FILENO, &saved_term) == 0;
	bool echo_off = false;

	fputs(prompt, stderr);
	s_password_signal = 0;

	// While echo is off, a signal restores the terminal before it takes effect.
	if (guarded) {
		struct sigaction sa = { .sa_handler = password_on_signal };
		struct termios term = saved_term;

		sigemptyset(&sa.sa_mask);

		for (size_t i = 0; i < n_signals; i++) {
			sigaction(signals[i], NULL, &saved_sa[i]);

			if (saved_sa[i].sa_handler != SIG_IGN) {
				sigaction(signals[i], &sa, NULL);
			}
		}

		term.c_lflag &= ~(tcflag_t)(ECHO | ECHONL);
		echo_off = tcsetattr(STDIN_FILENO, TCSAFLUSH, &term) == 0;
	}

	size_t len = 0;
	char c;
	int read_errno = 0;
	int rv = 0;

	// One byte at a time, so the rest of stdin is left for the aql prompt.
	while (len < cap && (rv = password_read_byte(&c, &read_errno)) == 1) {
		pw[len++] = c;

		if (c == '\n') {
			break;
		}
	}

	// A line that fills the bound is complete only if the input ends or the line does.
	bool cut = len == cap && pw[len - 1] != '\n' && (rv = password_read_byte(&c, &read_errno)) == 1 && c != '\n';

	pw[len] = 0;

	if (echo_off) {
		tcsetattr(STDIN_FILENO, TCSAFLUSH, &saved_term);
		fputc('\n', stderr);
	}

	if (guarded) {
		for (size_t i = 0; i < n_signals; i++) {
			sigaction(signals[i], &saved_sa[i], NULL);
		}

		// The signal ends aql, so the bytes read are wiped first.
		if (s_password_signal != 0) {
			wipe_free(pw, cap + 1);
			raise(s_password_signal);
			return NULL;
		}
	}

	// Reported after the terminal is restored. A read error isn't taken as the end of an empty password.
	if (rv < 0) {
		fprintf(stderr, "%s: cannot read the password from stdin: %s\n", opt, strerror(read_errno));
		wipe_free(pw, cap + 1);
		return NULL;
	}

	if (memchr(pw, 0, len) != NULL) {
		fprintf(stderr, "%s: password from stdin contains a NUL byte\n", opt);
		wipe_free(pw, cap + 1);
		return NULL;
	}

	// A cut-off line stays as read so the length check rejects it.
	if (! cut) {
		if (! typed) {
			password_trim(pw);
		}
		else if (len != 0 && pw[len - 1] == '\n') {
			pw[len - 1] = 0;
		}
	}

	// Every other password source refuses an empty password. Typed at a terminal, it stays allowed.
	if (! typed && pw[0] == 0) {
		fprintf(stderr, "%s: password from stdin is empty\n", opt);
		wipe_free(pw, cap + 1);
		return NULL;
	}

	if (cut_off != NULL) {
		*cut_off = cut;
	}

	return pw;
}

static bool
read_password(const asql_sa_config* sa, const char* opt, char** ptr, size_t max_len, bool first_line)
{
	const char* value = *ptr;
	char* pw;

	if (strncmp(value, "env:", 4) == 0) {
		const char* var = value + 4;

		if (*var == 0) {
			fprintf(stderr, "%s: env: requires a variable name\n", opt);
			return false;
		}

		if ((pw = password_env(opt, var)) == NULL ||
				(pw = password_fit(opt, pw, max_len, "value from environment variable ", var)) == NULL) {
			return false;
		}
	}
	else if (strncmp(value, "env-b64:", 8) == 0) {
		const char* var = value + 8;

		if (*var == 0) {
			fprintf(stderr, "%s: env-b64: requires a variable name\n", opt);
			return false;
		}

		char* b64 = password_env(opt, var);

		if (b64 == NULL) {
			return false;
		}

		pw = password_b64(opt, b64, "environment variable ", var);
		password_free(b64);

		if (pw == NULL ||
				(pw = password_fit(opt, pw, max_len, "decoded value from environment variable ", var)) == NULL) {
			return false;
		}
	}
	else if (strncmp(value, "b64:", 4) == 0) {
		if ((pw = password_b64(opt, value + 4, "b64: value", "")) == NULL ||
				(pw = password_fit(opt, pw, max_len, "decoded b64: value", "")) == NULL) {
			return false;
		}
	}
	else if (strncmp(value, "file:", 5) == 0) {
		const char* path = value + 5;

		if (*path == 0) {
			fprintf(stderr, "%s: file: requires a path\n", opt);
			return false;
		}

		if ((pw = password_file(opt, path, max_len, first_line)) == NULL ||
				(pw = password_fit(opt, pw, max_len, "value from file ", path)) == NULL) {
			return false;
		}
	}
	else if (sa != NULL && strncmp(value, "secrets:", 8) == 0) {
		if ((pw = password_secret(sa, opt, value)) == NULL ||
				(pw = password_fit(opt, pw, max_len, "value from ", value)) == NULL) {
			return false;
		}
	}
	else {
		return password_literal_fits(opt, value, max_len);
	}

	password_free(*ptr);
	*ptr = pw;
	return true;
}

static void
add_tls_host(asql_config* c, as_config* config) {
	as_host* config_p;
	int num_hosts = config->hosts->capacity;
	int tls_name_length = strlen(c->base.tls_name);

	for (int i = 0; i < num_hosts; i++) {
		config_p = (as_host*)as_vector_get(config->hosts, i);

		if( !config_p->tls_name) {
		config_p->tls_name = cf_malloc(strlen(c->base.tls_name) + 1);
		memcpy(config_p->tls_name, c->base.tls_name, tls_name_length);
		config_p->tls_name[tls_name_length] = 0;
		}
	}
}

// Refuses a negative value for an int setting, such as BLOB_LIMIT.
