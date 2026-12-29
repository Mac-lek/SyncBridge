import { z } from "zod";
import type { Page } from "./commit-batch";
import { RateLimitedError, type GitHubIssuesClient } from "./github-client";

const API_ORIGIN = "https://api.github.com";
/** GitHub asks for at least a minute when it gives no timing of its own. */
const DEFAULT_RETRY_MS = 60_000;

const issuesSchema = z.array(
  z.object({
    number: z.number().int(),
    node_id: z.string(),
    title: z.string(),
    body: z.string().nullable().optional(),
    html_url: z.string().url(),
    updated_at: z.string().datetime(),
    // Present only on pull requests, which this endpoint also returns.
    pull_request: z.unknown().optional(),
  }),
);

export interface GitHubRestOptions {
  owner: string;
  repo: string;
  /** Optional for public repositories, but anonymous calls get a far smaller rate limit. */
  token?: string;
  /** Replaced in tests. */
  fetch?: typeof fetch;
}

/** Reads a repository's issues, open and closed, 100 per page, oldest first. */
export class GitHubRestIssuesClient implements GitHubIssuesClient {
  constructor(private readonly options: GitHubRestOptions) {}

  /** The cursor is the "next" URL GitHub sent with the previous page. */
  async fetchPage(cursor: string | null): Promise<Page> {
    const { owner, repo, token, fetch: send = fetch } = this.options;
    const url = new URL(
      cursor ??
        `${API_ORIGIN}/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/issues` +
          "?state=all&sort=created&direction=asc&per_page=100",
    );
    // The cursor comes from the database. Never send the token anywhere else.
    if (url.origin !== API_ORIGIN) throw new Error(`refusing to fetch non-GitHub cursor: ${url.origin}`);

    const response = await send(url.toString(), {
      headers: {
        accept: "application/vnd.github+json",
        "user-agent": "issue-sync-client",
        "x-github-api-version": "2022-11-28",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      signal: AbortSignal.timeout(30_000),
    });

    if (!response.ok) {
      const retryAfterMs = rateLimitDelay(response);
      if (retryAfterMs !== null) throw new RateLimitedError(retryAfterMs);
      throw new Error(`GitHub responded ${response.status} for ${url.pathname}`);
    }

    const items = issuesSchema
      .parse(await response.json())
      .filter((issue) => issue.pull_request === undefined)
      .map((issue) => ({
        sequenceId: issue.number,
        title: issue.title,
        body: issue.body ?? null,
        externalId: issue.node_id,
        externalUrl: issue.html_url,
        externalUpdatedAt: new Date(issue.updated_at),
      }));

    const next = response.headers.get("link")?.match(/<([^>]+)>;\s*rel="next"/)?.[1];
    return { items, nextCursor: next ?? null };
  }
}

/** How long to wait if this response is a rate limit, or null if it is some other error. */
function rateLimitDelay(response: Response): number | null {
  if (response.status !== 403 && response.status !== 429) return null;

  const retryAfter = response.headers.get("retry-after");
  if (retryAfter !== null) return Number(retryAfter) * 1000 || DEFAULT_RETRY_MS;

  if (response.headers.get("x-ratelimit-remaining") === "0") {
    const resetMs = Number(response.headers.get("x-ratelimit-reset")) * 1000;
    return Math.max(1_000, resetMs - Date.now());
  }
  // A bare 403 is a permissions problem; waiting would not fix it.
  return response.status === 429 ? DEFAULT_RETRY_MS : null;
}
