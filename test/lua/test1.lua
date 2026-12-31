-- Copyright 2015 Aerospike
-- SPDX-License-Identifier: Apache-2.0

function foo()
   return 5
end

function arg_types(rec, a, b)
   return type(a) .. "/" .. type(b)
end
