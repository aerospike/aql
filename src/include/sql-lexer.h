// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Public API.
//
int as_sql_lexer(char* input, char** token, bool peek);
