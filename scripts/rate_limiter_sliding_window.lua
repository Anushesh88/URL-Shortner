-- KEYS[1] = sliding window key (e.g. rate_limit:sliding:<ip>)
-- ARGV[1] = window size in milliseconds
-- ARGV[2] = max allowed requests in window
-- ARGV[3] = unique request id (math.random is seeded identically on every
--           call, so requests in the same millisecond would overwrite each other)

local time = redis.call("TIME")
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local window = tonumber(ARGV[1])
local max_requests = tonumber(ARGV[2])
local clear_before = now - window

-- 1. Remove old timestamps outside the window
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", clear_before)

-- 2. Count requests currently in the window
local current_requests = redis.call("ZCARD", KEYS[1])

if current_requests < max_requests then
    -- 3. Record this request
    redis.call("ZADD", KEYS[1], now, ARGV[3])
    redis.call("PEXPIRE", KEYS[1], window)
    return {1, max_requests - current_requests - 1}
else
    return {0, 0}
end
