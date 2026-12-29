import { randomUUID } from "node:crypto";
import Redis from "ioredis";
import { loadEnv } from "../../src/config/env";
import type { Page } from "../../src/importer/commit-batch";
import type { GitHubIssuesClient } from "../../src/importer/github-client";
import { RateLimitedError } from "../../src/importer/github-client";
import { RateLimitedGitHubClient } from "../../src/importer/rate-limited-client";
import { RedisTokenBucket } from "../../src/ratelimit/token-bucket";

/**
 * Topic 4: rate limiting. These run against the Redis from docker-compose
 * (REDIS_URL). Each test uses its own random key so tests can't see each
 * other's buckets. Time is injected through `nowMs` wherever the exact
 * arithmetic matters, so nothing here sleeps to "wait for a refill".
 */
describe("RedisTokenBucket", () => {
  let redis: Redis;
  let key: string;

  beforeAll(() => {
    redis = new Redis(loadEnv().REDIS_URL);
  });

  afterAll(async () => {
    await redis.quit();
  });

  beforeEach(() => {
    key = `test-${randomUUID()}`;
  });

  afterEach(async () => {
    await redis.del(`ratelimit:${key}`);
  });

  const T0 = 1_000_000; // an arbitrary fixed "now", in ms

  it("lets a full bucket burst up to capacity, then denies", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 5, refillPerSec: 1 });

    // Five requests at the same instant all fit in the burst allowance...
    for (let i = 0; i < 5; i++) {
      expect((await bucket.tryAcquire(key, 1, T0)).allowed).toBe(true);
    }
    // ...the sixth doesn't.
    expect((await bucket.tryAcquire(key, 1, T0)).allowed).toBe(false);
  });

  it("tells a denied caller exactly how long until a token is available", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 1, refillPerSec: 2 }); // 1 token / 500ms
    await bucket.tryAcquire(key, 1, T0); // drain it

    const denied = await bucket.tryAcquire(key, 1, T0);
    expect(denied).toEqual({ allowed: false, retryAfterMs: 500 });

    // Not enough time yet (only 200ms in): still denied, with 300ms left to go.
    expect(await bucket.tryAcquire(key, 1, T0 + 200)).toEqual({ allowed: false, retryAfterMs: 300 });

    // After the advertised wait, it succeeds. retryAfterMs is a promise, not a guess.
    expect((await bucket.tryAcquire(key, 1, T0 + 500)).allowed).toBe(true);
  });

  it("refills at the sustained rate, so the long-run average is capped", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 10, refillPerSec: 1 });
    for (let i = 0; i < 10; i++) await bucket.tryAcquire(key, 1, T0); // drain

    // 3 seconds later, exactly 3 tokens have dripped in.
    let allowed = 0;
    for (let i = 0; i < 10; i++) {
      if ((await bucket.tryAcquire(key, 1, T0 + 3_000)).allowed) allowed++;
    }
    expect(allowed).toBe(3);
  });

  it("never banks more than capacity, no matter how long it sat idle", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 5, refillPerSec: 1 });
    await bucket.tryAcquire(key, 1, T0);

    // An hour of silence earns 3600 tokens' worth of refill, but the bucket
    // only holds 5. Otherwise a long idle period would license a huge burst.
    let allowed = 0;
    for (let i = 0; i < 20; i++) {
      if ((await bucket.tryAcquire(key, 1, T0 + 3_600_000)).allowed) allowed++;
    }
    expect(allowed).toBe(5);
  });

  it("supports requests that cost more than one token, all-or-nothing", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 5, refillPerSec: 1 });

    expect((await bucket.tryAcquire(key, 3, T0)).allowed).toBe(true); // 2 left
    // Needs 3 but only 2 remain: denied, AND the 2 are left untouched
    // (a denied request must not consume anything).
    expect((await bucket.tryAcquire(key, 3, T0)).allowed).toBe(false);
    expect((await bucket.tryAcquire(key, 2, T0)).allowed).toBe(true);
  });

  it("rejects a cost larger than capacity instead of making the caller wait forever", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 5, refillPerSec: 1 });
    await expect(bucket.tryAcquire(key, 6)).rejects.toThrow(/exceeds bucket capacity/);
  });

  it("admits exactly `capacity` requests when many workers race (the atomicity test)", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 10, refillPerSec: 0.001 }); // ~no refill

    // 100 concurrent requests, as if 100 workers hit the limiter at once.
    const results = await Promise.all(Array.from({ length: 100 }, () => bucket.tryAcquire(key, 1, T0)));

    expect(results.filter((r) => r.allowed)).toHaveLength(10);
  });

  it("shows WHY it must be atomic: a naive GET-then-SET version over-admits under the same race", async () => {
    // The obvious implementation, kept here only to demonstrate the bug.
    // All the GETs are in flight before any SET lands, so every caller sees
    // a full bucket and decides "I'm allowed".
    const capacity = 10;
    const naiveKey = `ratelimit:${key}:naive`;
    await redis.set(naiveKey, String(capacity));
    try {
      async function naiveTake(): Promise<boolean> {
        const tokens = Number(await redis.get(naiveKey));
        if (tokens < 1) return false;
        await redis.set(naiveKey, String(tokens - 1));
        return true;
      }

      const results = await Promise.all(Array.from({ length: 100 }, () => naiveTake()));

      // 10 tokens, and (far) more than 10 requests got through.
      expect(results.filter(Boolean).length).toBeGreaterThan(capacity);
    } finally {
      await redis.del(naiveKey);
    }
  });

  it("blockFor shuts a FULL bucket until the block ends, then restarts it empty", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 5, refillPerSec: 2 }); // 1 token / 500ms
    await bucket.tryAcquire(key, 1, T0); // bucket exists and is nearly full

    await bucket.blockFor(key, 5_000, T0);

    // Plenty of tokens a moment ago, but GitHub said stop: denied, and told the REMAINING block.
    expect(await bucket.tryAcquire(key, 1, T0 + 1_000)).toEqual({ allowed: false, retryAfterMs: 4_000 });
    // At the end of the block it is empty, not full -- the conservative restart
    // after a rate-limit response -- and refills from there.
    expect(await bucket.tryAcquire(key, 1, T0 + 5_000)).toEqual({ allowed: false, retryAfterMs: 500 });
    expect((await bucket.tryAcquire(key, 1, T0 + 5_500)).allowed).toBe(true);
  });

  it("blockFor extends a block but never shortens one", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 5, refillPerSec: 1 });

    expect(await bucket.blockFor(key, 5_000, T0)).toBe(5_000);
    // A second worker reports a shorter Retry-After: the longer block must win.
    expect(await bucket.blockFor(key, 1_000, T0)).toBe(5_000);
    expect(await bucket.blockFor(key, 8_000, T0)).toBe(8_000);
  });

  it("acquire() waits out the denial using the advertised retryAfterMs, then succeeds", async () => {
    const bucket = new RedisTokenBucket(redis, { capacity: 1, refillPerSec: 20 }); // 50ms per token
    await bucket.tryAcquire(key); // drain using real time

    const sleeps: number[] = [];
    const realSleep = (ms: number) => {
      sleeps.push(ms);
      return new Promise<void>((resolve) => setTimeout(resolve, ms));
    };

    await bucket.acquire(key, 1, realSleep);

    // It slept at least once, for about one refill interval, and then got through.
    expect(sleeps.length).toBeGreaterThanOrEqual(1);
    expect(sleeps[0]).toBeLessThanOrEqual(50);
  });
});

describe("RateLimitedGitHubClient", () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(loadEnv().REDIS_URL);
  });

  afterAll(async () => {
    await redis.quit();
  });

  it("throttles page fetches across several clients sharing one bucket key", async () => {
    const key = `test-${randomUUID()}`;
    let calls = 0;
    const inner: GitHubIssuesClient = {
      async fetchPage(): Promise<Page> {
        calls++;
        return { items: [], nextCursor: null };
      },
    };

    // 2 burst, then 10/sec => 6 fetches should take roughly (6-2)/10 = 400ms.
    // Three SEPARATE client objects (like three workers) share the one limit.
    const bucket = () => new RedisTokenBucket(redis, { capacity: 2, refillPerSec: 10 });
    const clients = [1, 2, 3].map(() => new RateLimitedGitHubClient(inner, bucket(), key));

    const start = Date.now();
    await Promise.all([...clients, ...clients].map((c) => c.fetchPage(null)));
    const elapsed = Date.now() - start;

    expect(calls).toBe(6);
    expect(elapsed).toBeGreaterThanOrEqual(300); // would be ~0 if the limit were per-client
    await redis.del(`ratelimit:${key}`);
  });

  it("closes the bucket for the whole fleet when GitHub answers with a rate-limit error", async () => {
    const key = `test-${randomUUID()}`;
    const limited: GitHubIssuesClient = {
      fetchPage: async () => {
        throw new RateLimitedError(2_000);
      },
    };
    const bucket = new RedisTokenBucket(redis, { capacity: 100, refillPerSec: 100 }); // wide open
    const workerA = new RateLimitedGitHubClient(limited, bucket, key);

    // Worker A gets the 429 and rethrows it so its batch can be rescheduled...
    await expect(workerA.fetchPage(null)).rejects.toBeInstanceOf(RateLimitedError);

    // ...and worker B, which never saw GitHub's response, is now held back too,
    // even though the bucket was nearly full and refills quickly.
    const next = await bucket.tryAcquire(key);
    expect(next.allowed).toBe(false);
    expect(next.retryAfterMs).toBeGreaterThan(1_500);
    await redis.del(`ratelimit:${key}`);
  });
});
