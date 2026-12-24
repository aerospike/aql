// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Includes.
//

#include <aerospike/as_error.h>
#include <aerospike/as_key.h>

#include <asql_key.h>

int asql_key_select_explain(asql_config* c, pk_config* p, as_key* key, as_error* err);
