import { RateLimitedError } from "../../src/importer/github-client";
import { GitHubRestIssuesClient } from "../../src/importer/github-rest-client";

const issue = (number: number, extra: object = {}) => ({
  number,
  node_id: `node-${number}`,
  title: `issue ${number}`,
  body: "text",
  html_url: `https://github.com/acme/repo/issues/${number}`,
  updated_at: "2026-01-01T00:00:00Z",
  ...extra,
});

function client(response: Response) {
  const send = jest.fn(async () => response);
  return { send, github: new GitHubRestIssuesClient({ owner: "acme", repo: "repo", token: "t", fetch: send }) };
}

describe("GitHubRestIssuesClient", () => {
  it("maps issues, skips pull requests and follows the next link", async () => {
    const next = "https://api.github.com/repositories/1/issues?page=2";
    const { github } = client(
      new Response(JSON.stringify([issue(1, { body: null }), issue(2, { pull_request: {} })]), {
        headers: { link: `<${next}>; rel="next"` },
      }),
    );

    const page = await github.fetchPage(null);

    expect(page.nextCursor).toBe(next);
    expect(page.items).toEqual([
      {
        sequenceId: 1,
        title: "issue 1",
        body: null,
        externalId: "node-1",
        externalUrl: "https://github.com/acme/repo/issues/1",
        externalUpdatedAt: new Date("2026-01-01T00:00:00Z"),
      },
    ]);
  });

  it("returns a null cursor on the last page", async () => {
    const { github } = client(new Response("[]"));
    expect((await github.fetchPage(null)).nextCursor).toBeNull();
  });

  it("turns Retry-After into a RateLimitedError", async () => {
    const { github } = client(new Response("", { status: 429, headers: { "retry-after": "7" } }));
    await expect(github.fetchPage(null)).rejects.toMatchObject({ retryAfterMs: 7_000 });
  });

  it("treats an exhausted quota as a rate limit", async () => {
    const reset = String(Math.floor(Date.now() / 1000) + 120);
    const { github } = client(
      new Response("", { status: 403, headers: { "x-ratelimit-remaining": "0", "x-ratelimit-reset": reset } }),
    );
    await expect(github.fetchPage(null)).rejects.toBeInstanceOf(RateLimitedError);
  });

  it("treats a plain 403 as an ordinary error", async () => {
    const { github } = client(new Response("", { status: 403 }));
    await expect(github.fetchPage(null)).rejects.toThrow("GitHub responded 403");
  });

  it("never sends the token to another host", async () => {
    const { github, send } = client(new Response("[]"));
    await expect(github.fetchPage("https://example.com/issues")).rejects.toThrow("non-GitHub");
    expect(send).not.toHaveBeenCalled();
  });
});
