// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

//==========================================================
// Includes.
//

#include <asql_tokenizer.h>

//==========================================================
// Public API.
//

aconfig* aql_parse_insert(tokenizer* tknzr);
aconfig* aql_parse_explain(tokenizer* tknzr);
aconfig* aql_parse_delete(tokenizer* tknzr);
aconfig* aql_parse_execute(tokenizer* tknzr);

aconfig* aql_parse_select(tokenizer* tknzr);
aconfig* aql_parse_aggregate(tokenizer* tknzr);

aconfig* aql_parse_registerudf(tokenizer* tknzr);
aconfig* aql_parse_removeudf(tokenizer* tknzr);

aconfig* aql_parse_show(tokenizer* tknzr);
aconfig* aql_parse_desc(tokenizer* tknzr);

aconfig* aql_parse_killquery(tokenizer* tknzr);
aconfig* aql_parse_killscan(tokenizer* tknzr);

aconfig* aql_parse_run(tokenizer* tknzr);

aconfig* aql_parserun_set(tokenizer* tknzr);
aconfig* aql_parserun_get(tokenizer* tknzr);
aconfig* aql_parserun_reset(tokenizer* tknzr);
aconfig* aql_parserun_print(tokenizer* tknzr);
aconfig* aql_parserun_system(tokenizer* tknzr);
