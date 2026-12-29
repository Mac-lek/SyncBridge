import type { Database } from "../infra/db/client";
import { reapExpiredLeases } from "./lease";

export interface ReaperOptions {
  intervalMs?: number;
  onError?: (err: unknown) => void;
}

/**
 * Runs reapExpiredLeases on a loop. The next tick is scheduled only after the
 * current one finishes, so a slow database can't pile up overlapping reaps.
 */
export function startReaper(
  db: Database,
  { intervalMs = 10_000, onError = (err) => console.error("reaper failed", err) }: ReaperOptions = {},
): { stop(): Promise<void> } {
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;
  let running: Promise<void> = Promise.resolve();

  function schedule(): void {
    timer = setTimeout(() => {
      running = reapExpiredLeases(db)
        .then(() => undefined)
        .catch(onError)
        .finally(() => {
          if (!stopped) schedule();
        });
    }, intervalMs);
  }
  schedule();

  return {
    /** Resolves once any reap already in flight has finished. */
    async stop() {
      stopped = true;
      clearTimeout(timer);
      await running;
    },
  };
}
