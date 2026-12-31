-- Copyright 2026 Aerospike
-- SPDX-License-Identifier: Apache-2.0

-- A record UDF for background EXECUTE jobs: sets bin to value in every record the scan or query reaches.
function mark(rec, bin, value)
    rec[bin] = value
    aerospike:update(rec)
end
