import type { Page } from "./commit-batch";

/** The one thing the importer needs from GitHub. Tests supply fakes. */
export interface GitHubIssuesClient {
  /** `cursor` is null for the first page. */
  fetchPage(cursor: string | null): Promise<Page>;
}

/** GitHub told us to slow down. `retryAfterMs` is how long it asked us to wait. */
export class RateLimitedError extends Error {
  constructor(readonly retryAfterMs: number) {
    super(`rate limited by GitHub; retry after ${retryAfterMs}ms`);
    this.name = "RateLimitedError";
  }
}
