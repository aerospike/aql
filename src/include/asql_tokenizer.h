// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

//==========================================================
// Includes.
//

#include <stdio.h>

#include <sql-lexer.h>


//==========================================================
// Typedefs & Constants.
//

typedef struct tokenizer
{
  char* tok;
  char* ocmd;
} tokenizer;


//=========================================================
// Inlines and Macros.
//

static inline void
get_next_token (tokenizer* tknzr)
{
	as_sql_lexer(0, &tknzr->tok, false);
}

static inline char*
peek_next_token(tokenizer *tknzr)
{
  char* peek;
  as_sql_lexer(0, &peek, true);
  return peek;
}

//==========================================================
// Public API.
//

void init_tokenizer (tokenizer* tknzr, char* cmd);
void destroy_tokenizer (tokenizer* tknzr);
void predicting_parse_error (tokenizer* tknzr);


