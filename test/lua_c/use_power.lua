-- Copyright 2015 Aerospike
-- SPDX-License-Identifier: Apache-2.0

function call_go(r, a_number)
    local power = require("power")
    local r = power.go(a_number);
    info(r)
    return r
end
