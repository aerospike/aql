// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Includes.
//



//==========================================================
// Typedefs & constants.
//

typedef struct scan_config {
	atype type;
	asql_optype optype;

	asql_name ns;
	asql_name set;

	select_param s;
	udf_param u;

	asql_value* limit;
} scan_config;


//=========================================================
// Public API.
//

int asql_scan(asql_config* c, aconfig* ac);
