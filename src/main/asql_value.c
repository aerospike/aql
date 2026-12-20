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

#include <errno.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/as_bin.h>
#include <aerospike/as_log_macros.h>

#include <json.h>
#include <jansson.h>
#include <asql_value.h>
#include <asql.h>


//==========================================================
// Typedefs & constants.
//
typedef struct asql_type_s {
	char* name;
	asql_value_type_t vtype;
} asql_type_t;

static asql_type_t asql_types[] = {
	// Integer type names:
	{ "DECIMAL", ASQL_VALUE_TYPE_INT },
	{ "INT", ASQL_VALUE_TYPE_INT },
	{ "NUMERIC", ASQL_VALUE_TYPE_INT },

	// Float type names:
	{ "FLOAT", ASQL_VALUE_TYPE_FLOAT },
	{ "REAL", ASQL_VALUE_TYPE_FLOAT },

	// GeoJSON type name:
	{ "GEOJSON", ASQL_VALUE_TYPE_GEOJSON },

	// JSON type name:
	{ "JSON", ASQL_VALUE_TYPE_JSON },

	// List type:
	{ "LIST", ASQL_VALUE_TYPE_LIST },

	// Map type:
	{ "MAP", ASQL_VALUE_TYPE_MAP },

	// String type names:
	{ "CHAR", ASQL_VALUE_TYPE_STRING },
	{ "STRING", ASQL_VALUE_TYPE_STRING },
	{ "TEXT", ASQL_VALUE_TYPE_STRING },
	{ "VARCHAR", ASQL_VALUE_TYPE_STRING },

	// Bool type:
	{ "BOOL", ASQL_VALUE_TYPE_BOOL },


	// End of the type name
	{ NULL, ASQL_VALUE_TYPE_NONE }
};

//=========================================================
// Forward Declarations.
//



//=========================================================
// Public API.
//

bool
asql_bin_name_check(as_error* err, const char* name)
{
	size_t len = name ? strlen(name) : 0;

	if (len == 0) {
		as_error_update(err, AEROSPIKE_ERR_CLIENT, "Bin name is empty");
		return false;
	}

	if (len > AS_BIN_NAME_MAX_LEN) {
		as_error_update(err, AEROSPIKE_ERR_CLIENT,
		                "Bin name is too long: '%s'", name);
		return false;
	}

	return true;
}

// The name a bin or map key is shown by, which the caller frees; NULL if out of memory. With pk, as for a bin, the
// name PK is \PK, apart from the record's key, which is shown as PK. With dollar, as in JSON, a name that starts
// with $ gets a backslash in front, as \$blob, apart from aql's {"$blob": ...} forms. A name that starts with a
// backslash then gets another, so that \PK and \$blob stay apart from the names shown that way.
char*
asql_shown_name(const char* name, bool pk, bool dollar)
{
	if (name == NULL) {
		return NULL;
	}

	bool escape = name[0] == '\\' || (dollar && name[0] == '$') || (pk && strcmp(name, "PK") == 0);
	size_t len = strlen(name);
	char* shown = malloc(len + 2);

	if (shown == NULL) {
		return NULL;
	}

	if (escape) {
		shown[0] = '\\';
	}

	memcpy(shown + (escape ? 1 : 0), name, len + 1);
	return shown;
}

int
asql_set_args(as_error* err, as_vector* udfargs, as_arraylist* arglist)
{
	if (!udfargs) {
		as_arraylist_append(arglist, (as_val*)&as_nil);
		return 0;
	}

	for (uint16_t i = 0; i < udfargs->size; i++) {

		asql_value* value = as_vector_get(udfargs, i);

		switch (value->type) {
			case AS_INTEGER: {
				as_arraylist_append_int64(arglist, value->u.i64);
				break;
			}
			case AS_DOUBLE: {
				as_arraylist_append_double(arglist, value->u.dbl);
				break;
			}
			case AS_STRING: {
				char* str = value->u.str;

				if (!str) {
					as_arraylist_append(arglist, (as_val*)&as_nil);
					break;
				}

				// TODO: In-band type to be deprecated in favor
				// of ASQL internal value type.
				if (!strncmp(str, "JSON", 4)
						|| (ASQL_VALUE_TYPE_JSON == value->vt)
						|| (ASQL_VALUE_TYPE_LIST == value->vt)
						|| (ASQL_VALUE_TYPE_MAP == value->vt)) {

					json_t* json = json_string(str);

					as_val* val = NULL;
					if (json) {
						val = as_json_arg((char*)json_string_value(json),
										  value->vt);
						json_decref(json);
					}
					if (val) {
						as_arraylist_append(arglist, val);
					}
					else {
						return as_error_update(
								err, AEROSPIKE_ERR_CLIENT,
								"Error: Value is invalid JSON: %s", str);
					}
				}
				else {
					// Transfer ownership of string from asql_value to as_val.
					as_arraylist_append(arglist,
										(as_val*)as_string_new_strdup(str));
				}
				break;
			}
			case AS_BOOLEAN:
			{
				as_val* bol;

				if (value->u.bol) {
					bol = as_boolean_toval(&as_true);
				} else {
					bol = as_boolean_toval(&as_false);
				}

				as_arraylist_append(arglist, bol);
				break;
			}
			case AS_NIL: {
				as_arraylist_append(arglist, (as_val*)&as_nil);
				break;
			}

			default: {
				return as_error_update(err, AEROSPIKE_ERR_CLIENT,
									   "Error: Invalid type: %d",
									   value->type);
			}
		}
	}
	return 0;
}

void
asql_free_value(void* ptr)
{
	asql_value* value = (asql_value* )ptr;
	if (value &&
			(value->type == AS_STRING ||
			 value->type == AS_GEOJSON)) {
		if (value->u.str) {
			free(value->u.str);
		}
	}
}

// Return the ASQL internal value type for the given type name,
// or ASQL_VALUE_TYPE_NONE if no such type exists.
asql_value_type_t
asql_value_type_from_type_name(char* str)
{
	asql_value_type_t vtype = ASQL_VALUE_TYPE_NONE;
	int i = 0;
	while (asql_types[i].name) {
		if (!strcasecmp(asql_types[i].name, str)) {
			vtype = asql_types[i].vtype;
			break;
		}
		i++;
	}

	return vtype;
}

//==========================================================
// The text of a value in table and raw output.
//

typedef struct text_buf_s {
	char* buf;
	size_t len;
	size_t cap;
	// Out of memory: buf is NULL, and nothing more is added.
	bool failed;
} text_buf;

static void
text_add(text_buf* t, const char* s, size_t n)
{
	if (t->failed) {
		return;
	}

	if (t->len + n + 1 > t->cap) {
		size_t cap = t->cap ? t->cap : 64;

		while (t->len + n + 1 > cap) {
			cap *= 2;
		}

		char* buf = realloc(t->buf, cap);

		if (buf == NULL) {
			free(t->buf);
			t->buf = NULL;
			t->len = 0;
			t->cap = 0;
			t->failed = true;
			return;
		}

		t->buf = buf;
		t->cap = cap;
	}

	memcpy(t->buf + t->len, s, n);
	t->len += n;
	t->buf[t->len] = 0;
}

static void
text_add_str(text_buf* t, const char* s)
{
	text_add(t, s, strlen(s));
}

// The language that serialized a blob, or NULL for a generic blob.
const char*
asql_bytes_language(as_bytes_type type)
{
	switch (type) {
		case AS_BYTES_JAVA:
			return "java";
		case AS_BYTES_CSHARP:
			return "csharp";
		case AS_BYTES_PYTHON:
			return "python";
		case AS_BYTES_RUBY:
			return "ruby";
		case AS_BYTES_PHP:
			return "php";
		case AS_BYTES_ERLANG:
			return "erlang";
		default:
			return NULL;
	}
}

// The name of a vector's element type, or NULL for a type aql doesn't know.
static const char*
vector_type_name(as_vector_element_type type)
{
	switch (type) {
		case AS_VECTOR_ELEMENT_TYPE_FLOAT16:
			return "float16";
		case AS_VECTOR_ELEMENT_TYPE_INT32:
			return "int32";
		case AS_VECTOR_ELEMENT_TYPE_FLOAT32:
			return "float32";
		case AS_VECTOR_ELEMENT_TYPE_FLOAT64:
			return "float64";
		default:
			return NULL;
	}
}

bool
asql_vector_decode(const as_bytes* bytes, asql_vector* out)
{
	as_error err;
	as_vector_value* vec = as_vector_value_from_bytes(&err, bytes);

	// The reason shows with VERBOSE on, as a format version aql's client doesn't know can't be told from damage.
	if (vec == NULL) {
		as_log_debug("vector bin doesn't decode: %s", err.message);
		return false;
	}

	const char* type = vector_type_name(vec->element_type);
	double* values = type ? malloc(sizeof(double) * vec->dimensions) : NULL;

	if (values == NULL) {
		as_vector_value_destroy(vec);
		return false;
	}

	bool ok = true;

	switch (vec->element_type) {
		case AS_VECTOR_ELEMENT_TYPE_FLOAT16: {
			float* halves = malloc(sizeof(float) * vec->dimensions);

			ok = halves != NULL &&
					as_vector_value_get_float16_as_float(&err, vec, halves, vec->dimensions) == AEROSPIKE_OK;

			if (halves != NULL && ! ok) {
				as_log_debug("float16 vector bin doesn't convert: %s", err.message);
			}

			for (uint32_t i = 0; ok && i < vec->dimensions; i++) {
				values[i] = halves[i];
			}

			free(halves);
			break;
		}
		case AS_VECTOR_ELEMENT_TYPE_INT32: {
			const int32_t* v = as_vector_value_get_int32(vec);

			for (uint32_t i = 0; i < vec->dimensions; i++) {
				values[i] = v[i];
			}
			break;
		}
		case AS_VECTOR_ELEMENT_TYPE_FLOAT32: {
			const float* v = as_vector_value_get_float32(vec);

			for (uint32_t i = 0; i < vec->dimensions; i++) {
				values[i] = v[i];
			}
			break;
		}
		default: {
			const double* v = as_vector_value_get_float64(vec);

			for (uint32_t i = 0; i < vec->dimensions; i++) {
				values[i] = v[i];
			}
			break;
		}
	}

	if (ok) {
		out->element_type = vec->element_type;
		out->type = type;
		out->element_size = as_vector_element_type_size(vec->element_type);
		out->dimensions = vec->dimensions;
		out->values = values;
	}
	else {
		free(values);
	}

	as_vector_value_destroy(vec);
	return ok;
}

void
asql_vector_destroy(asql_vector* vec)
{
	free(vec->values);
	vec->values = NULL;
}

// Whether text read back as a float16 gives the same float16 as value.
static bool
same_float16(const char* text, float value)
{
	float values[2] = { strtof(text, NULL), value };
	as_error err;
	as_vector_value* vec = as_vector_value_new_float16_from_float(&err, values, 2);

	if (vec == NULL) {
		return false;
	}

	const uint16_t* halves = as_vector_value_get_float16(vec);
	bool same = halves[0] == halves[1];

	as_vector_value_destroy(vec);
	return same;
}

// The shortest text of a number that reads back as the same value of the type, as 0.12 for the float32 nearest
// 0.12, rather than 0.119999997, and 0.1 for the double nearest 0.1, rather than 0.10000000000000001. Used for
// a vector's elements and, as FLOAT64, for a double in JSON output.
void
asql_number_text(char* buf, size_t size, double value, as_vector_element_type type)
{
	if (type == AS_VECTOR_ELEMENT_TYPE_INT32) {
		snprintf(buf, size, "%.0f", value);
		return;
	}

	int most = type == AS_VECTOR_ELEMENT_TYPE_FLOAT64 ? 17 : 9;

	for (int digits = 1; digits <= most; digits++) {
		snprintf(buf, size, "%.*g", digits, value);

		bool same;

		switch (type) {
			case AS_VECTOR_ELEMENT_TYPE_FLOAT16:
				same = same_float16(buf, (float)value);
				break;
			case AS_VECTOR_ELEMENT_TYPE_FLOAT32:
				same = strtof(buf, NULL) == (float)value;
				break;
			default:
				same = strtod(buf, NULL) == value;
				break;
		}

		if (same) {
			break;
		}
	}

	// %g writes 100 at 1 digit as 1e+02: a value from 1 to 1e17 is written in full, as 100. Its digits are the
	// shortest text's, followed by zeros: printing the value itself would show what it holds exactly, as
	// 30000001024 for the float32 nearest 3e10.
	char* e = strchr(buf, 'e');

	if (e != NULL) {
		int exponent = atoi(e + 1);

		if (exponent >= 0 && exponent < 17) {
			char digits[32];
			size_t n = 0;

			for (const char* p = buf; p < e && n < sizeof(digits); p++) {
				if (*p >= '0' && *p <= '9') {
					digits[n++] = *p;
				}
			}

			char out[64];
			size_t o = 0;
			size_t whole = (size_t)exponent + 1;

			if (buf[0] == '-') {
				out[o++] = '-';
			}

			for (size_t i = 0; i < whole; i++) {
				out[o++] = i < n ? digits[i] : '0';
			}

			if (n > whole) {
				out[o++] = '.';

				for (size_t i = whole; i < n; i++) {
					out[o++] = digits[i];
				}
			}

			out[o] = 0;
			snprintf(buf, size, "%s", out);
		}
	}
}

// A vector as table and raw output show it: the element type and dimensions, then as many values as limit
// bytes hold (at least one), then ... if there are more: VECTOR(float32[768]: 0.12, -0.5, ...). Without
// types, only the values, as [0.12, -0.5, ...]. 0 shows every value.
static void
text_add_vector(text_buf* t, const asql_vector* vec, uint32_t limit, bool types)
{
	uint32_t shown = vec->dimensions;

	if (limit != 0) {
		uint32_t fit = limit / vec->element_size;

		if (fit == 0) {
			fit = 1;
		}

		if (fit < shown) {
			shown = fit;
		}
	}

	char num[64];

	if (types) {
		snprintf(num, sizeof(num), "VECTOR(%s[%u]: ", vec->type, vec->dimensions);
		text_add_str(t, num);
	}
	else {
		text_add_str(t, "[");
	}

	for (uint32_t i = 0; i < shown; i++) {
		if (i > 0) {
			text_add_str(t, ", ");
		}

		asql_number_text(num, sizeof(num), vec->values[i], vec->element_type);
		text_add_str(t, num);
	}

	if (shown < vec->dimensions) {
		text_add_str(t, ", ...");
	}

	text_add_str(t, types ? ")" : "]");
}

// A blob as table and raw output show it: BLOB(0001ABFF), cut to limit bytes (0 for all) as
// BLOB(779 B: 000A...), and with its language if one serialized it, as BLOB(java, ACED0005). Without types,
// only the hex, after the size when cut. A HyperLogLog shows only its size, as HLL(779 B), and a vector its
// values, or its size if it doesn't decode.
static void
text_add_bytes(text_buf* t, const as_bytes* bytes, uint32_t limit, bool types)
{
	static const char hex[] = "0123456789ABCDEF";
	uint32_t size = as_bytes_size((as_bytes*)bytes);
	char num[64];

	if (bytes->type == AS_BYTES_VECTOR) {
		asql_vector vec;

		if (asql_vector_decode(bytes, &vec)) {
			text_add_vector(t, &vec, limit, types);
			asql_vector_destroy(&vec);
			return;
		}
	}

	if (bytes->type == AS_BYTES_HLL || bytes->type == AS_BYTES_VECTOR) {
		snprintf(num, sizeof(num), "%s(%u B)", bytes->type == AS_BYTES_HLL ? "HLL" : "VECTOR", size);
		text_add_str(t, num);
		return;
	}

	const char* language = asql_bytes_language(bytes->type);
	bool cut = limit != 0 && size > limit;
	uint32_t shown = cut ? limit : size;

	if (types) {
		text_add_str(t, "BLOB(");

		if (language) {
			text_add_str(t, language);
			text_add_str(t, ", ");
		}
	}

	if (cut) {
		snprintf(num, sizeof(num), "%u B: ", size);
		text_add_str(t, num);
	}

	const uint8_t* data = as_bytes_get((as_bytes*)bytes);

	for (uint32_t i = 0; i < shown; i++) {
		char pair[2] = { hex[data[i] >> 4], hex[data[i] & 0xf] };
		text_add(t, pair, 2);
	}

	if (cut) {
		text_add_str(t, "...");
	}

	if (types) {
		text_add_str(t, ")");
	}
}

static void text_add_val(text_buf* t, const as_val* val);

// The text of a list or map so far, and whether an entry needs a separator before it.
typedef struct entries_text_s {
	text_buf* t;
	bool sep;
} entries_text;

static bool
text_add_list_entry(as_val* val, void* udata)
{
	entries_text* e = (entries_text*)udata;

	if (e->sep) {
		text_add_str(e->t, ", ");
	}

	text_add_val(e->t, val);
	e->sep = true;
	return true;
}

static bool
text_add_map_entry(const as_val* key, const as_val* val, void* udata)
{
	entries_text* m = (entries_text*)udata;

	if (m->sep) {
		text_add_str(m->t, ", ");
	}

	text_add_val(m->t, key);
	text_add_str(m->t, ":");
	text_add_val(m->t, val);
	m->sep = true;
	return true;
}

// A value inside a list or map, in the C client's form for every type but a blob, which is shown as at the
// top level. A value with no text shows as <NULL>, as the C client prints a list element.
static void
text_add_val(text_buf* t, const as_val* val)
{
	if (val == NULL || val->count == 0) {
		text_add_str(t, "<NULL>");
		return;
	}

	switch (as_val_type(val)) {
		case AS_BYTES:
			text_add_bytes(t, (const as_bytes*)val, g_config->base.blob_limit, g_config->base.outputtypes);
			return;

		case AS_LIST: {
			entries_text e = { .t = t, .sep = false };

			text_add_str(t, "[");
			as_list_foreach((as_list*)val, text_add_list_entry, &e);
			text_add_str(t, "]");
			return;
		}

		case AS_MAP: {
			entries_text e = { .t = t, .sep = false };

			text_add_str(t, "{");
			as_map_foreach((as_map*)val, text_add_map_entry, &e);
			text_add_str(t, "}");
			return;
		}

		default: {
			char* str = as_val_tostring(val);

			text_add_str(t, str ? str : "<NULL>");
			free(str);
			return;
		}
	}
}

char*
asql_bytes_str(const as_bytes* bytes, uint32_t limit, bool types)
{
	text_buf t = { 0 };

	text_add_bytes(&t, bytes, limit, types);

	if (t.failed) {
		return NULL;
	}

	return t.buf ? t.buf : strdup("");
}

char*
asql_val_str(const as_val* val)
{
	// In some instances, C-client can return as_val with count=0.
	// In such cases, we should not be calling as_val_to_string.
	if (val->count == 0) {
		return NULL;
	}

	bool types = g_config->base.outputtypes;

	if (as_val_type(val) == AS_BYTES) {
		return asql_bytes_str((const as_bytes*)val, g_config->base.blob_limit, types);
	}

	if (as_val_type(val) == AS_LIST || as_val_type(val) == AS_MAP) {
		text_buf body = { 0 };
		text_add_val(&body, val);

		if (body.failed || ! types) {
			return body.buf;
		}

		const char* name = "LIST";

		if (as_val_type(val) == AS_MAP) {
			switch (((as_map*)val)->flags) {
				case 1:
					name = "KEY_ORDERED_MAP";
					break;
				case 3:
					name = "KEY_VALUE_ORDERED_MAP";
					break;
				default:
					name = "MAP";
					break;
			}
		}

		text_buf str = { 0 };
		text_add_str(&str, name);
		text_add_str(&str, "('");
		text_add(&str, body.buf, body.len);
		text_add_str(&str, "')");
		free(body.buf);
		return str.buf;  // NULL if out of memory
	}

	char* str = as_val_tostring(val);

	if (types && str && AS_GEOJSON == as_val_type(val)) {
		size_t len = strlen(str) + 10;
		char* str2 = malloc(len);

		// Not str, which would print the GeoJSON as a string.
		if (str2 == NULL) {
			free(str);
			return NULL;
		}

		snprintf(str2, len, "GeoJSON(%s)", str);
		char* c;
		if ((c = index(str2, '"'))) {
			*c = '\'';
		}
		if ((c = rindex(str2, '"'))) {
			*c = '\'';
		}
		free(str);
		str = str2;
	}

	return str;
}

// Parse a value string as the specified value type.
// Return 0 if successful, < 0 otherwise.
int
asql_parse_value_as(char* s, asql_value* value, asql_value_type_t vtype)
{
	size_t len = strlen(s);

	if (!len) {
		return -1;
	}

	// Special case.
	if (!strcasecmp(s, "NULL")) {
		value->type = AS_STRING;
		value->u.str = 0;
		return 0;
	}

	// A quoted value is read without its quotes, so '' is empty.
	if (len >= 2 && (*s == '\'' || *s == '\"') && s[len - 1] == *s) {
		s++;
		len -= 2;
	}

	char* text = strndup(s, len);
	int rv = 0;

	if (text == NULL) {
		return -1;
	}

	switch (vtype) {
		case ASQL_VALUE_TYPE_INT: {
			char* end;
			errno = 0;
			int64_t val = strtoll(text, &end, 0);

			// A number beyond an int64 is ERANGE, and would be stored as INT64_MAX or INT64_MIN.
			if (end == text || *end || errno != 0) {
				fprintf(stderr, "Error!  Cannot cast \"%s\" to int!\n", text);
				rv = -2;
				break;
			}

			value->type = AS_INTEGER;
			value->u.i64 = val;
			break;
		}
		case ASQL_VALUE_TYPE_FLOAT: {
			char* end;
			errno = 0;
			double dbl = strtod(text, &end);

			// A number beyond a double is ERANGE with an infinity, which would be stored. A number too small for
			// one is ERANGE with a finite result, which is kept.
			if (end == text || *end || (errno == ERANGE && isinf(dbl))) {
				fprintf(stderr, "Error!  Cannot cast \"%s\" to float!\n", text);
				rv = -2;
				break;
			}

			value->type = AS_DOUBLE;
			value->u.dbl = dbl;
			break;
		}
		case ASQL_VALUE_TYPE_BOOL: {
			// true or false, or the start of either, or an integer, which is true unless 0.
			char* end;
			int64_t val = strtoll(text, &end, 0);

			if (len && !strncasecmp(text, "true", len)) {
				value->u.bol = true;
			}
			else if (len && !strncasecmp(text, "false", len)) {
				value->u.bol = false;
			}
			else if (end != text && !*end) {
				value->u.bol = val != 0;
			}
			else {
				fprintf(stderr, "Error!  Cannot cast \"%s\" to bool!\n", text);
				rv = -2;
				break;
			}

			value->type = AS_BOOLEAN;
			break;
		}
		case ASQL_VALUE_TYPE_GEOJSON:
		case ASQL_VALUE_TYPE_JSON:
		case ASQL_VALUE_TYPE_LIST:
		case ASQL_VALUE_TYPE_MAP:
		case ASQL_VALUE_TYPE_STRING: {
			if (ASQL_VALUE_TYPE_GEOJSON == vtype) {
				value->type = AS_GEOJSON;
			}
			else {
				value->type = AS_STRING;
			}

			value->u.str = text;
			text = NULL;
			break;
		}
		default:
			fprintf(stderr, "Error!  Unknown ASQL value type: %d\n", vtype);
			rv = -2;
			break;
	}

	free(text);

	if (rv == 0) {
		// Save the ASQL-internal value type for eventual processing.
		value->vt = vtype;
	}

	return rv;
}
