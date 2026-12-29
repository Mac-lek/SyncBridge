import { rankOf, score } from "../../src/search/score";

describe("search scoring", () => {
  it("ranks by the first expected issue found", () => {
    expect(rankOf([5, 9, 7], [7, 9])).toBe(2);
    expect(rankOf([5], [7])).toBeNull();
  });

  it("averages hits and reciprocal ranks, counting misses as zero", () => {
    expect(score([1, 2, 10, null])).toEqual({ hitAt1: 0.25, hitAt5: 0.5, mrr: (1 + 0.5 + 0.1) / 4 });
  });
});
