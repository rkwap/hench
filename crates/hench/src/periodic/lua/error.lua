-- PERIODIC_ERROR: records why a schedule cannot fire (a definition this process cannot read, a
-- template that cannot be pushed, a timetable without a next tick), if the schedule still
-- exists (a deleted one is never recreated) with the same definition: the error is not that of
-- the one an operator put in its place meanwhile. PERIODIC_FIRE clears it once the schedule
-- fires again.
--
-- KEYS: [1] periodic:<name>. ARGV: [1] the error, [2] when (ms), [3] the definition's digest.
-- Returns 1 recorded, 0 no such schedule, or another definition.

if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
if (redis.call('HGET', KEYS[1], 'digest') or '') ~= ARGV[3] then return 0 end
redis.call('HSET', KEYS[1], 'error', ARGV[1], 'error_at', ARGV[2])
return 1
