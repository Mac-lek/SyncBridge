import { eq } from "drizzle-orm";
import type { Database } from "../infra/db/client";
import { importJobs } from "../infra/db/schema";
import { backoffMs } from "./backoff";
import { commitBatch, ZombieCommitError } from "./commit-batch";
import { RateLimitedError, type GitHubIssuesClient } from "./github-client";
import { leaseBatch, releaseLease, renewLease } from "./lease";

export type WorkOutcome =
  | "idle" // nothing claimable right now
  | "committed" // fetched and committed one page
  | "lost_lease" // someone else took the batch; our work was discarded
  | "released" // the attempt failed; batch rescheduled with a delay
  | "failed"; // the attempt failed and the batch is out of attempts: given up on

export interface WorkerOptions {
  workerId: string;
  /** How often to renew while fetching. Must be well under the lease duration. */
  heartbeatMs?: number;
  /**
   * Called with the error whenever an attempt fails and is rescheduled.
   * processOneBatch turns failures into outcomes instead of throwing, so
   * without this hook they would vanish silently.
   */
  onError?: (err: unknown, outcome: WorkOutcome) => void;
}

/**
 * Claims one batch, fetches its page, commits it. The cycle every worker
 * repeats, and the place where the pieces of Topics 3 and 4 meet:
 *
 *   leaseBatch     -> "this page is mine, token N"
 *   renewLease     -> "still working" (while the slow part runs)
 *   commitBatch    -> "write it, gated by token N"
 *   releaseLease   -> "that attempt failed; give it back, retry later"
 *
 * Every failure funnels into ONE path, releaseLease; only the parameters
 * differ:
 * - Ordinary error (GitHub 500, network): back off exponentially, and the
 *   attempt counts toward MAX_ATTEMPTS.
 * - RateLimitedError: wait as long as GitHub asked, and refund the attempt --
 *   being told to slow down says nothing about whether the page is bad.
 * - Worker dies before it can release: no code runs at all, the lease expires,
 *   and the reaper reaches the same 'pending' state. Releasing is just the
 *   fast path to the same place.
 *
 * Heartbeat says we lost the lease: stop early. Skipping the commit is
 * only an optimization -- commitBatch's fencing check would reject us
 * anyway -- but it saves doing doomed work.
 */
export async function processOneBatch(
  db: Database,
  client: GitHubIssuesClient,
  options: WorkerOptions,
): Promise<WorkOutcome> {
  const { workerId, heartbeatMs = 20_000, onError } = options;

  const batch = await leaseBatch(db, workerId);
  if (!batch) return "idle";

  let lostLease = false;
  // The heartbeat runs while fetchPage is awaiting. If renewLease returns
  // false we flip a flag; we can't cancel the in-flight HTTP call, but we
  // won't commit its result.
  const heartbeat = setInterval(() => {
    renewLease(db, batch)
      .then((ok) => {
        if (!ok) lostLease = true;
      })
      .catch(() => {
        // A failed heartbeat (DB blip) is not proof we lost the lease; the
        // next tick or the commit-time fencing check decides.
      });
  }, heartbeatMs);

  try {
    const page = await client.fetchPage(batch.cursorIn);
    if (lostLease) return "lost_lease";

    const [job] = await db.select().from(importJobs).where(eq(importJobs.id, batch.jobId));
    await commitBatch(db, batch, job!.projectId, page);
    return "committed";
  } catch (err) {
    if (err instanceof ZombieCommitError) return "lost_lease";

    const result =
      err instanceof RateLimitedError
        ? await releaseLease(db, batch, { delayMs: err.retryAfterMs, refundAttempt: true, reason: "rate_limited" })
        : await releaseLease(db, batch, { delayMs: backoffMs(batch.attempts) });

    // "lost" means the batch was already taken over; the new owner deals
    // with it and our error is no longer relevant.
    const outcome: WorkOutcome = result === "lost" ? "lost_lease" : result;
    if (outcome !== "lost_lease") onError?.(err, outcome);
    return outcome;
  } finally {
    clearInterval(heartbeat);
  }
}

/**
 * Keeps working until nothing is claimable RIGHT NOW. A batch in backoff
 * doesn't count as claimable, so this can return while retries are still
 * pending; a long-running service would call it again on a timer (or sleep
 * until the earliest `not_before`).
 */
export async function runWorker(db: Database, client: GitHubIssuesClient, options: WorkerOptions): Promise<number> {
  let committed = 0;
  for (;;) {
    const outcome = await processOneBatch(db, client, options);
    if (outcome === "idle") return committed;
    if (outcome === "committed") committed++;
  }
}
