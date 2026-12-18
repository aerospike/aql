# toml

aql's copy of [tomlc99](https://github.com/cktan/tomlc99), the TOML parser that reads the Aerospike tools config files (`astools.conf`).

`toml.c` is upstream commit [`6240132`](https://github.com/cktan/tomlc99/commit/624013252b4c40eb9d0938ebd6bf604902a577f5) (2018-01-04, "Small fix for WIN32"), with the local patches below. A later copy of tomlc99 has to carry them over, or they are lost.

## Local patches

| File | Patch | Why | Where |
| --- | --- | --- | --- |
| `toml.h` | `#include <stdio.h>` | `toml_parse_file()` takes a `FILE*`. | aql's first commit |
| `toml.c` | `SKIP_NEWLINES` stops at end of input | An unclosed array, as in `a = [`, made the parser loop forever at end of file. | TOOLS-4752 (aerospike/aql#122) |
| `toml.c` | `MAX_NESTING` (100) for inline tables and arrays | Each level recurses, so a file nested 100,000 levels deep overflowed the stack. Deeper nesting is refused with "nested too deep". | TOOLS-4752 (aerospike/aql#122) |
| `Makefile` | `EXT_CFLAGS` | aql's Makefile passes its hardening flags (stack protection, `_FORTIFY_SOURCE`, PIC) to the library. | TOOLS-4752 (aerospike/aql#122) |
| `toml.c` | `toml_parse_file()` reads at most `TOML_FILE_MAX` (4 MiB), growing its buffer geometrically | A file such as `/dev/zero`, or a pipe that never ends, was read until memory ran out. | TOOLS-4794 |
| `toml.c` | `toml_parse_file()` refuses a NUL byte | `toml_parse()` stops at the first NUL, so whatever followed it, such as an `[include]` or `[secret-agent]` section, was passed over without an error. | TOOLS-4794 |
| `toml.c` | Buffers that held the file's text are wiped before they're freed: the read buffer, each raw value (`xfree_kval()`, `xfree_arr()`), `normalize_string()`'s output on an error, and the tail `kill_line_ending_backslash()` moves past. The read buffer and `normalize_string()`'s output grow with `malloc()` and a copy, not `realloc()` | A config file may hold a password, and a freed buffer kept it in memory. `realloc()` can move a buffer and leave the old copy behind. | TOOLS-4794 |

Other Aerospike tools that carry the same file likely have the same bugs.
