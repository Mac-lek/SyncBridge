import type { RedisTokenBucket } from "../ratelimit/token-bucket";
import type { Page } from "./commit-batch";
import { RateLimitedError, type GitHubIssuesClient } from "./github-client";

/**
 * Puts a shared token bucket in front of a GitHub client. Every worker using
 * the same `key` draws from one budget, and a rate-limit response seen by any
 * of them closes the bucket for all of them.
 */
export class RateLimitedGitHubClient implements GitHubIssuesClient {
  constructor(
    private readonly inner: GitHubIssuesClient,
    private readonly bucket: RedisTokenBucket,
    private readonly key: string,
  ) {}

  async fetchPage(cursor: string | null): Promise<Page> {
    await this.bucket.acquire(this.key);
    try {
      return await this.inner.fetchPage(cursor);
    } catch (err) {
      if (err instanceof RateLimitedError) await this.bucket.blockFor(this.key, err.retryAfterMs);
      // Rethrown either way: the worker decides what happens to the batch.
      throw err;
    }
  }
}
