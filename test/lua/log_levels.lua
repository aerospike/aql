-- Copyright 2026 Aerospike
-- SPDX-License-Identifier: Apache-2.0

-- Logs a line at each level, then counts the records. aql runs the stream function too, for the last stage, and the
-- C client logs these lines from that run at its own log level, which VERBOSE sets.

local function one(rec)
  return 1
end

local function add(a, b)
  return a + b
end

function probe(stream)
  warn("probe-warn")
  info("probe-info")
  debug("probe-debug")
  trace("probe-trace")
  return stream : map(one) : reduce(add)
end
