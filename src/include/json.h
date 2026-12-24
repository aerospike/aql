// Copyright 2015 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Includes.
//

#include <aerospike/as_bin.h>
#include <aerospike/as_record.h>
#include <aerospike/as_types.h>

#include <asql_value.h>


//==========================================================
// Public API.
//

int as_json_print(const as_val*);
as_val* as_json_arg(char*, asql_value_type_t);
void as_json_print_as_val(const as_val* val, int indent, bool metadata, bool no_bins);
