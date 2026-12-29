import { chunkIssue } from "../../src/search/chunk";

describe("chunkIssue", () => {
  it("uses the title alone when there is no body", () => {
    expect(chunkIssue("crash", null)).toEqual(["crash"]);
  });

  it("packs short paragraphs together and repeats the title on every chunk", () => {
    expect(chunkIssue("t", "aaaa\n\nbbbb\n\ncccc", 10)).toEqual(["t\n\naaaa\n\nbbbb", "t\n\ncccc"]);
  });

  it("cuts a paragraph that is longer than a chunk", () => {
    expect(chunkIssue("t", "abcdefgh", 3)).toEqual(["t\n\nabc", "t\n\ndef", "t\n\ngh"]);
  });
});
