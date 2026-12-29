import { EMBEDDING_DIMENSIONS } from "../../src/infra/db/schema";
import { geminiEmbedder } from "../../src/search/embedder";

const vector = (n: number) => new Array<number>(EMBEDDING_DIMENSIONS).fill(n);
const ok = (...ns: number[]) => new Response(JSON.stringify({ embeddings: ns.map((n) => ({ values: vector(n) })) }));

describe("geminiEmbedder", () => {
  it("sends one request per text, with the task in the text", async () => {
    const send = jest.fn(async (_url: unknown, _init?: RequestInit) => ok(1, 2));
    const vectors = await geminiEmbedder({ apiKey: "k", fetch: send }).embed(["a", "b"], "query");

    expect(vectors).toEqual([vector(1), vector(2)]);
    const { requests } = JSON.parse(String(send.mock.calls[0]![1]!.body));
    expect(requests.map((r: { content: { parts: { text: string }[] } }) => r.content.parts[0]!.text)).toEqual([
      "task: search result | query: a",
      "task: search result | query: b",
    ]);
  });

  it("waits out a rate limit", async () => {
    const responses = [new Response("", { status: 429, headers: { "retry-after": "2" } }), ok(1)];
    const sleep = jest.fn(async () => undefined);
    const embedder = geminiEmbedder({ apiKey: "k", fetch: async () => responses.shift()!, sleep });

    expect(await embedder.embed(["a"], "document")).toEqual([vector(1)]);
    expect(sleep).toHaveBeenCalledWith(2_000);
  });

  it("retries a timeout and a server error", async () => {
    const send = jest
      .fn<Promise<Response>, []>()
      .mockRejectedValueOnce(new Error("The operation was aborted due to timeout"))
      .mockResolvedValueOnce(new Response("", { status: 503 }))
      .mockResolvedValueOnce(ok(1));
    const embedder = geminiEmbedder({ apiKey: "k", fetch: send, sleep: async () => undefined });

    expect(await embedder.embed(["a"], "document")).toEqual([vector(1)]);
    expect(send).toHaveBeenCalledTimes(3);
  });

  it("reports other failures with the status", async () => {
    const embedder = geminiEmbedder({ apiKey: "k", fetch: async () => new Response("bad key", { status: 400 }) });
    await expect(embedder.embed(["a"], "query")).rejects.toThrow("400: bad key");
  });
});
