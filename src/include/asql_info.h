// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

//==========================================================
// Includes.
//


//==========================================================
// Typedefs & Constants.
//

typedef struct info_config {
	atype type;
	asql_optype optype;

	char* cmd;
	char* backout_cmd;
	bool is_ddl;
} info_config;

//=========================================================
// Public API.
//

int asql_info(asql_config* c, aconfig* ac);
info_config* asql_info_config_create(int optype, char* cmd, char* backout_cmd, bool is_ddl);
