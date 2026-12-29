import { backoffMs } from "../../src/importer/backoff";

describe("backoffMs", () => {
  const lowest = () => 0;
  const highest = () => 1;

  it("doubles the ceiling with each attempt and guarantees half of it", () => {
    expect([1, 2, 3].map((n) => backoffMs(n, highest))).toEqual([1_000, 2_000, 4_000]);
    expect([1, 2, 3].map((n) => backoffMs(n, lowest))).toEqual([500, 1_000, 2_000]);
  });

  it("is capped at 60 seconds", () => {
    expect(backoffMs(50, highest)).toBe(60_000);
  });

  it("treats a refunded attempt count of 0 like the first attempt", () => {
    expect(backoffMs(0, highest)).toBe(1_000);
  });
});
