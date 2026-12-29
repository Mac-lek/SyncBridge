export interface Score {
  hitAt1: number;
  hitAt5: number;
  /** Mean reciprocal rank: 1 for first place, 1/2 for second, 0 if absent. */
  mrr: number;
}

/** 1-based position of the first expected issue among the results, or null. */
export function rankOf(results: number[], expected: number[]): number | null {
  const i = results.findIndex((n) => expected.includes(n));
  return i === -1 ? null : i + 1;
}

export function score(ranks: (number | null)[]): Score {
  const share = (value: (rank: number) => number) =>
    ranks.reduce<number>((sum, r) => sum + (r === null ? 0 : value(r)), 0) / ranks.length;
  return { hitAt1: share((r) => (r === 1 ? 1 : 0)), hitAt5: share((r) => (r <= 5 ? 1 : 0)), mrr: share((r) => 1 / r) };
}
