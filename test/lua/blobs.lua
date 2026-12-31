-- Copyright 2026 Aerospike
-- SPDX-License-Identifier: Apache-2.0

-- Stores bytes in a bin with a type, for the blob output tests. hex is the bytes, two hex digits each; type is the
-- bytes type, such as 4 for a generic blob, 7 for one Java serialized or 9 for one Python pickled.
function typed(rec, bin, hex, type)
    local b = bytes(#hex / 2)

    for i = 1, #hex / 2 do
        b[i] = tonumber(hex:sub(2 * i - 1, 2 * i), 16)
    end

    bytes.set_type(b, type)
    rec[bin] = b
    aerospike:update(rec)
end
