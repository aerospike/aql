// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Includes.
//

#include <aerospike/as_hashmap.h>
#include <aerospike/as_record.h>

//==========================================================
// Typedefs & constants.
//

typedef enum {
	DELETE_OP = 0,
	WRITE_OP = 1,
	READ_OP = 2
} pk_op;

typedef struct pk_config {
	atype type;
	asql_optype optype;
	bool explain;

	pk_op op;

	asql_name ns;
	asql_name set;

	insert_param i;
	select_param s;
	udf_param u;
	asql_value key;
} pk_config;


//=========================================================
// Public API.
//

int asql_key(asql_config* c, aconfig* ac);
void asql_record_set_renderer(as_record* rec, as_hashmap* m, char* bin_name, as_val* val);
