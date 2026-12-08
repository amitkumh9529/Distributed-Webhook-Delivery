-- Atomically moves due jobs from the retry sorted set back onto the FIFO work queue.
-- Executed on Redis's single thread so N worker schedulers require zero locks or leader election.
--
-- KEYS[1] = webhooks:retry   (ZSET scored by due epoch ms)
-- KEYS[2] = webhooks:queue   (LIST)
-- ARGV[1] = now (epoch ms)
-- ARGV[2] = batch limit (bounds single-threaded Redis block time)

local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])

for i = 1, #due do
    local job = due[i]
    redis.call('ZREM', KEYS[1], job)
    redis.call('LPUSH', KEYS[2], job)
end

return due
