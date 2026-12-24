// Copyright 2022 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once


//==========================================================
// Typedefs & constants.
//

struct asql_config;
struct asql_set_option_s;


//==========================================================
// Public API.
//

bool config_init(asql_config* c, int argc, char *argv[], char** cmd, char** fname, bool* print_only);
void config_free(asql_config* c);
void print_config_help(int argc, char* argv[]);

void option_init(asql_config* c, struct asql_set_option_s* table);
void option_free(struct asql_set_option_s* table);
bool option_set(struct asql_config* c, char* name, char* value);
bool option_reset(struct asql_config* c, char* name);
bool option_get(struct asql_config* c, char* name);
void print_option_help();

bool lua_userpath_fits(const char* path);
void verbose_set_log_level(bool verbose);

void wipe(void* buf, size_t size);
void password_free(char* pw);
