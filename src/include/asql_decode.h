// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stdint.h>

#include <aerospike/as_error.h>
#include <aerospike/as_key.h>


//=========================================================
// Public API.
//

bool asql_digest_from_hex(as_error* err, as_digest_value dig, const char* in);
bool asql_digest_from_b64(as_error* err, as_digest_value dig, const char* in);
char* asql_b64_decode_str(const char* in, uint32_t* out_size);
