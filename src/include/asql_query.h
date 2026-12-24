// Copyright 2015 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Includes.
//


//==========================================================
// Typedefs & constants.
//

typedef enum asql_query_type_e {
	ASQL_QUERY_TYPE_NONE,
	ASQL_QUERY_TYPE_EQUALITY,
	ASQL_QUERY_TYPE_RANGE,
	ASQL_QUERY_TYPE_WITHIN, // GeoJSON Point-Within-Region Lookup
	ASQL_QUERY_TYPE_CONTAINS // GeoJSON Region-Cointains-Point Lookup
} asql_query_type_t;

typedef struct {
	as_val_t type;
	asql_query_type_t qtype; // Geospatial query type
	asql_value beg;  // NUMERIC Range Lookup
	asql_value end;
	asql_name ibname; //Lookup w/ IndexedBinName (e.g. WHERE ibn = 4)
} asql_where;

typedef struct sk_config {
	atype type;
	asql_optype optype;

	asql_name ns;
	asql_name set;

	select_param s;
	udf_param u;

	asql_name itype;

	asql_where where;
	asql_where* where2;

	asql_value* limit;
} sk_config;

//=========================================================
// Public API.
//

int asql_query(asql_config* c, aconfig* ac);
