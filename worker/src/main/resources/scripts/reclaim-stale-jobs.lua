-- Atomically adopts orphaned in-flight jobs and reclaims stale jobs from dead workers.
-- Executed on Redis's single thread so N worker sweeps run concurrently with zero locks.
--
-- KEYS[1] = webhooks:processing  (LIST — source of truth for in-flight jobs)
-- KEYS[2] = webhooks:inflight    (ZSET — job JSON -> pickup epoch ms)
-- KEYS[3] = webhooks:queue       (LIST — FIFO work queue)
-- ARGV[1] = now (epoch ms)
-- ARGV[2] = staleBefore (epoch ms; anything <= this was held past the 60s ceiling)
-- ARGV[3] = batch limit per phase (bounds single-threaded Redis block time)
--
-- Returns { adopted_count, pruned_count, { reclaimed_job_json_strings } }

local limit = tonumber(ARGV[3])

-- Phase 1: Adopt orphans (jobs parked in processing with no inflight timestamp,
-- e.g. from a crash in the gap between BRPOPLPUSH and ZADD).
-- NX ensures we never overwrite a healthy worker's real pickup timestamp.
local adopted = 0
local parked = redis.call('LRANGE', KEYS[1], 0, limit - 1)
for i = 1, #parked do
    adopted = adopted + redis.call('ZADD', KEYS[2], 'NX', ARGV[1], parked[i])
end

-- Phase 2: Reclaim stale jobs (held longer than staleAfter = 60s = 6x HTTP timeout).
-- LREM against KEYS[1] (source of truth) decides whether the job is truly still parked
-- or merely leftover index litter from a release crash.
local stale = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[2], 'LIMIT', 0, limit)
local reclaimed = {}
local pruned = 0

for i = 1, #stale do
    local job = stale[i]
    local removed = redis.call('LREM', KEYS[1], 1, job)
    redis.call('ZREM', KEYS[2], job)

    if removed > 0 then
        redis.call('LPUSH', KEYS[3], job)
        reclaimed[#reclaimed + 1] = job
    else
        pruned = pruned + 1
    end
end

return { adopted, pruned, reclaimed }
