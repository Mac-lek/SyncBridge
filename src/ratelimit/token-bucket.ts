import type { Redis } from "ioredis";

/**
 * Token bucket, from first principles.
 *
 * Picture a bucket that holds at most `capacity` tokens. Every request must
 * take `cost` tokens out; if there aren't enough, the request is denied.
 * Tokens drip back in at `refillPerSec`, but never past `capacity`.
 *
 * Two numbers, two jobs:
 *   - refillPerSec = the SUSTAINED rate you allow (the long-run average).
 *   - capacity     = the BURST you allow (how much can be spent at once after
 *                    a quiet period).
 * That's why it beats a fixed window ("100 per minute"), which lets a client
 * spend 100 at 0:59 and 100 more at 1:00 -- double the rate at the boundary.
 *
 * No timer refills the bucket. We refill LAZILY: store (tokens, lastSeen) and,
 * on each request, add `elapsed * rate` before deciding. Nothing runs when
 * nobody is asking, and an idle bucket costs nothing.
 *
 * Why Lua in Redis instead of GET / compute / SET in TypeScript: that sequence
 * is a read-modify-write. With many workers, N of them can GET the same
 * "10 tokens left", each decide "I'm allowed", and each SET 9 -- so 10 tokens
 * admit N requests. Redis runs a Lua script as ONE uninterruptible step, so
 * the read, the refill math, and the write can't interleave with anyone else.
 * (This is the same bug class as Topic 1's check-then-insert; the cure is the
 * same too: make the check and the write a single atomic operation.)
 *
 * Why Redis's clock (TIME) and not the worker's: workers' clocks drift apart.
 * Mixing them would make one worker's "now" appear to be in another's past
 * and refill tokens wrongly. One shared clock removes the disagreement.
 */
const TAKE_SCRIPT = `
local key        = KEYS[1]
local capacity   = tonumber(ARGV[1])
local rate       = tonumber(ARGV[2])  -- tokens per second
local cost       = tonumber(ARGV[3])
local override   = ARGV[4]            -- '' in production; a fixed "now" (ms) in tests

local now
if override ~= '' then
  now = tonumber(override)
else
  local t = redis.call('TIME')
  now = t[1] * 1000 + math.floor(t[2] / 1000)
end

local state  = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts     = tonumber(state[2])

if tokens == nil then
  -- First sighting of this key: a brand-new bucket starts full.
  tokens = capacity
  ts = now
end

-- A stored timestamp in the FUTURE means the bucket was blocked (see
-- BLOCK_SCRIPT): the server told us to stop until then. Deny without touching
-- state, and report the time remaining, so callers sleep the whole block
-- instead of polling every 1/rate seconds. (Side effect: if Redis's clock
-- jumps backwards, the bucket stays shut until it catches up -- the
-- conservative way to fail.)
if ts > now then
  return { 0, ts - now }
end

-- Lazy refill.
local elapsed = now - ts
tokens = math.min(capacity, tokens + (elapsed / 1000) * rate)

local allowed = 0
local retryAfterMs = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  -- How long until enough tokens have dripped in? Tell the caller exactly,
  -- so it can sleep that long instead of guessing and polling.
  retryAfterMs = math.ceil(((cost - tokens) / rate) * 1000)
end

redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(now))
-- An idle bucket refills to full anyway, so forgetting it after that is
-- indistinguishable from remembering it. Keeps Redis from growing forever.
redis.call('PEXPIRE', key, math.ceil((capacity / rate) * 1000) * 2)

return { allowed, retryAfterMs }
`;

/**
 * Slam the bucket shut until now + blockMs: tokens to 0, and "last refill"
 * set into the future so TAKE_SCRIPT denies outright (its ts > now check)
 * until then.
 *
 * This is how a 429 / Retry-After from GitHub reaches EVERY worker, not just
 * the one that got the response. Without it, the other nine workers would
 * keep spending tokens, each earning its own 429.
 *
 * It only ever extends a block, never shortens one: two workers reporting
 * different Retry-After values must leave the longer one in force.
 */
const BLOCK_SCRIPT = `
local key      = KEYS[1]
local blockMs  = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local rate     = tonumber(ARGV[3])
local override = ARGV[4]

local now
if override ~= '' then
  now = tonumber(override)
else
  local t = redis.call('TIME')
  now = t[1] * 1000 + math.floor(t[2] / 1000)
end

local existing = tonumber(redis.call('HGET', key, 'ts')) or 0
local until_ts = math.max(existing, now + blockMs)

redis.call('HSET', key, 'tokens', '0', 'ts', tostring(until_ts))
redis.call('PEXPIRE', key, (until_ts - now) + math.ceil((capacity / rate) * 1000) * 2)
return until_ts - now
`;

export interface BucketConfig {
  /** Max tokens held == max burst. */
  capacity: number;
  /** Tokens added per second == sustained rate. */
  refillPerSec: number;
}

export interface TakeResult {
  allowed: boolean;
  /** 0 when allowed; otherwise how long until `cost` tokens will be available. */
  retryAfterMs: number;
}

export class RedisTokenBucket {
  constructor(
    private readonly redis: Redis,
    private readonly config: BucketConfig,
  ) {
    if (config.capacity <= 0 || config.refillPerSec <= 0) {
      throw new Error("capacity and refillPerSec must be positive");
    }
  }

  /**
   * Non-blocking: take `cost` tokens if available, else say how long to wait.
   * `nowMs` exists for tests; production leaves it undefined and Redis's own
   * clock is used.
   */
  async tryAcquire(key: string, cost = 1, nowMs?: number): Promise<TakeResult> {
    if (cost > this.config.capacity) {
      // Could never be satisfied -- the bucket never holds that many. Failing
      // loudly beats waiting forever.
      throw new Error(`cost ${cost} exceeds bucket capacity ${this.config.capacity}`);
    }
    const [allowed, retryAfterMs] = (await this.redis.eval(
      TAKE_SCRIPT,
      1,
      `ratelimit:${key}`,
      this.config.capacity,
      this.config.refillPerSec,
      cost,
      nowMs === undefined ? "" : String(nowMs),
    )) as [number, number];
    return { allowed: allowed === 1, retryAfterMs };
  }

  /**
   * Shut the bucket for `blockMs` for every caller sharing this key (e.g.
   * after GitHub answered 429 with a Retry-After). Returns the block's
   * remaining length in ms, which is longer than `blockMs` if a longer
   * block was already in force.
   */
  async blockFor(key: string, blockMs: number, nowMs?: number): Promise<number> {
    return (await this.redis.eval(
      BLOCK_SCRIPT,
      1,
      `ratelimit:${key}`,
      blockMs,
      this.config.capacity,
      this.config.refillPerSec,
      nowMs === undefined ? "" : String(nowMs),
    )) as number;
  }

  /**
   * Blocking: wait until `cost` tokens are available, then take them.
   *
   * We sleep for the exact retryAfterMs, then try again. We must try again
   * (not assume success) because other waiters wake around the same moment
   * and may take the token first; the loser just gets a fresh retryAfterMs.
   */
  async acquire(
    key: string,
    cost = 1,
    sleep: (ms: number) => Promise<void> = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  ): Promise<void> {
    for (;;) {
      const result = await this.tryAcquire(key, cost);
      if (result.allowed) return;
      await sleep(result.retryAfterMs);
    }
  }
}
