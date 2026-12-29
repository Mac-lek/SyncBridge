const BASE_MS = 1_000;
const MAX_MS = 60_000;

/**
 * Exponential backoff with "equal jitter". The ceiling doubles with each
 * attempt (1s, 2s, 4s, ...) up to MAX_MS. Half of it is guaranteed, so a
 * retry is never immediate; the other half is random, so batches that failed
 * together don't all come back together.
 *
 * `random` is a parameter so tests can pin it.
 */
export function backoffMs(attempts: number, random: () => number = Math.random): number {
  const ceiling = Math.min(MAX_MS, BASE_MS * 2 ** Math.max(0, attempts - 1));
  return Math.round(ceiling / 2 + random() * (ceiling / 2));
}
