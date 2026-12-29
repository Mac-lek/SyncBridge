import { geminiGenerator } from "../../src/search/generator";

const reply = (finishReason: string, parts: object[]) =>
  new Response(JSON.stringify({ candidates: [{ finishReason, content: { parts } }] }));

describe("geminiGenerator", () => {
  it("parses the JSON reply and ignores thinking", async () => {
    const send = async () => reply("STOP", [{ text: "hmm", thought: true }, { text: '{"a":1}' }]);
    expect(await geminiGenerator({ apiKey: "k", fetch: send }).generate("s", "p", {})).toEqual({ a: 1 });
  });

  it("rejects a cut-off answer", async () => {
    const send = async () => reply("MAX_TOKENS", [{ text: '{"a":' }]);
    await expect(geminiGenerator({ apiKey: "k", fetch: send }).generate("s", "p", {})).rejects.toThrow("MAX_TOKENS");
  });

  it("does not retry a used-up daily quota", async () => {
    const send = jest.fn(async () => new Response("RequestsPerDay exceeded", { status: 429 }));
    await expect(geminiGenerator({ apiKey: "k", fetch: send }).generate("s", "p", {})).rejects.toThrow("429");
    expect(send).toHaveBeenCalledTimes(1);
  });
});
