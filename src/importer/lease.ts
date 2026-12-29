import { and, eq } from "drizzle-orm";
import { sql } from "drizzle-orm";
import type { Database } from "../infra/db/client";
import { withTransaction } from "../infra/db/client";
import { importBatches } from "../infra/db/schema";

const LEASE_DURATION_MS = 60_000;

/**
 * A batch that has been leased this many times without completing is given up
 * on (status 'failed') instead of being retried forever. Counting LEASES, not
 * errors, means it also catches a page that kills its worker outright --
 * no error is ever recorded in that case, but the attempts still add up.
 */
export const MAX_ATTEMPTS = 5;

export interface LeasedBatch {
  id: string;
  jobId: string;
  seq: number;
  cursorIn: string | null;
  fencingToken: number;
  /** How many times this batch has been leased, including this lease. */
  attempts: number;
}

/**
 * Claims exactly one pending batch for `workerId`, or returns null if there's
 * nothing left to claim.
 *
 * Two Postgres features do the real work here, which is why this is raw SQL
 * instead of the query builder:
 *
 * - `FOR UPDATE SKIP LOCKED`: if another worker's transaction already has a
 *   row locked (mid-claim), this query skips it instead of blocking on it.
 *   That's what lets N workers claim N different batches concurrently with
 *   zero contention, while still making it impossible for two of them to
 *   claim the SAME row -- a real row lock still prevents that.
 * - `nextval('import_fencing_token_seq')`: every successful claim gets a
 *   strictly higher fencing token than any claim before it, including a
 *   previous claim on this exact row. That's the "permission slip" a worker
 *   carries into commitBatch.
 *
 * Batches in backoff (`not_before` in the future) are invisible here. That is
 * the whole backoff mechanism on the claiming side: no scheduler, no timer --
 * the batch simply isn't a candidate until the clock catches up.
 */
export async function leaseBatch(db: Database, workerId: string, now: Date = new Date()): Promise<LeasedBatch | null> {
  const leaseExpiresAt = new Date(now.getTime() + LEASE_DURATION_MS);

  const result = await db.execute<{
    id: string;
    job_id: string;
    seq: number;
    cursor_in: string | null;
    fencing_token: number;
    attempts: number;
  }>(sql`
    WITH candidate AS (
      SELECT id FROM import_batches
      WHERE status = 'pending'
        AND (not_before IS NULL OR not_before <= ${now})
      ORDER BY seq
      FOR UPDATE SKIP LOCKED
      LIMIT 1
    )
    UPDATE import_batches b
    SET status = 'in_progress',
        locked_by = ${workerId},
        lease_expires_at = ${leaseExpiresAt},
        not_before = NULL,
        retry_reason = NULL,
        attempts = b.attempts + 1,
        fencing_token = nextval('import_fencing_token_seq')
    FROM candidate c
    WHERE b.id = c.id
    RETURNING b.id, b.job_id, b.seq, b.cursor_in, b.fencing_token, b.attempts
  `);

  const row = result.rows[0];
  if (!row) return null;

  return {
    id: row.id,
    jobId: row.job_id,
    seq: row.seq,
    cursorIn: row.cursor_in,
    fencingToken: Number(row.fencing_token),
    attempts: Number(row.attempts),
  };
}

/**
 * Heartbeat: a worker that's still busy calls this periodically to push its
 * lease expiry forward, so a slow-but-healthy worker isn't mistaken for a
 * dead one by the reaper.
 *
 * Returns true if the lease was extended, false if this worker no longer
 * holds the batch -- in which case it should STOP working on it right now
 * instead of finding out at commit time after wasting the effort.
 *
 * The WHERE clause is the same fencing idea as commitBatch:
 * - `fencing_token = $ours`: if the batch was reaped and re-leased, the token
 *   moved on and this matches zero rows. Without this, a zombie's heartbeat
 *   would overwrite the NEW owner's lease_expires_at and silently corrupt its
 *   timing.
 * - `status = 'in_progress'`: the reaper resets status but NOT the token. So
 *   in the window after a reap and before anyone re-leases, the token still
 *   matches; only the status check tells us the lease was revoked.
 *
 * Note it deliberately does NOT require the lease to be unexpired. A lease
 * that has expired but not yet been reaped is still ours -- nobody has taken
 * it -- so a late heartbeat can safely rescue it.
 */
export async function renewLease(
  db: Database,
  batch: Pick<LeasedBatch, "id" | "fencingToken">,
  now: Date = new Date(),
): Promise<boolean> {
  const leaseExpiresAt = new Date(now.getTime() + LEASE_DURATION_MS);
  const result = await db.execute(sql`
    UPDATE import_batches
    SET lease_expires_at = ${leaseExpiresAt}
    WHERE id = ${batch.id}
      AND fencing_token = ${batch.fencingToken}
      AND status = 'in_progress'
    RETURNING id
  `);
  return result.rows.length === 1;
}

export interface ReleaseOptions {
  /** How long the batch should stay invisible to leaseBatch. */
  delayMs: number;
  /**
   * Hand this attempt back. For failures that aren't the batch's fault -- a
   * rate-limit response says "slow down", not "this page is broken" -- so they
   * must not count toward MAX_ATTEMPTS. Otherwise a busy hour could push
   * perfectly good pages into 'failed'.
   */
  refundAttempt?: boolean;
  /**
   * Recorded next to not_before so the delay is explainable later. Defaults
   * to "error". Kept separate from refundAttempt on purpose: "don't count
   * it" and "why it happened" are different facts that merely correlate today.
   */
  reason?: "error" | "rate_limited";
  now?: Date;
}

/**
 * "Give the batch back now" instead of making everyone wait out the lease.
 * Returns:
 *   "released" -> back to pending, invisible until now + delayMs
 *   "failed"   -> out of attempts: the batch (and its job) are marked failed
 *   "lost"     -> this worker no longer owns the batch; nothing was changed
 *
 * Release is an optimization on top of the reaper, not a second recovery
 * path: the end state ('pending') is exactly what the reaper produces, just
 * sooner and with a backoff delay. If the worker dies before it can call
 * this, the lease still expires and the reaper still cleans up.
 *
 * The fencing token in the WHERE is essential. Without it, a zombie worker A
 * whose batch was already taken over by B could "release" it: B's healthy,
 * actively-heartbeating batch flips to pending, a third worker C leases it,
 * and now B and C do the same work while B silently becomes a zombie.
 * `batch.attempts` is safe to read from memory: only a new lease changes it,
 * and a new lease changes the token, which would fail the WHERE.
 */
export async function releaseLease(
  db: Database,
  batch: LeasedBatch,
  { delayMs, refundAttempt = false, reason = "error", now = new Date() }: ReleaseOptions,
): Promise<"released" | "failed" | "lost"> {
  const attempts = batch.attempts - (refundAttempt ? 1 : 0);
  const exhausted = attempts >= MAX_ATTEMPTS;

  return withTransaction(db, async (tx) => {
    const updated = await tx
      .update(importBatches)
      .set({
        status: exhausted ? "failed" : "pending",
        attempts,
        notBefore: exhausted ? null : new Date(now.getTime() + delayMs),
        // Set together with not_before, in the same UPDATE: a row can never
        // show a delay without its reason, or a reason without a delay.
        retryReason: exhausted ? null : reason,
        lockedBy: null,
        leaseExpiresAt: null,
      })
      .where(
        and(
          eq(importBatches.id, batch.id),
          eq(importBatches.fencingToken, batch.fencingToken),
          eq(importBatches.status, "in_progress"),
        ),
      )
      .returning({ id: importBatches.id });

    if (updated.length === 0) return "lost";
    if (exhausted) await failJobsWithFailedBatches(tx);
    return exhausted ? "failed" : "released";
  });
}

/**
 * A job can't finish if one of its pages is permanently failed (later pages
 * depend on this page's cursor), so the job fails with it -- in the same
 * transaction, so a job is never left 'running' with a dead batch.
 */
async function failJobsWithFailedBatches(tx: Pick<Database, "execute">): Promise<void> {
  await tx.execute(sql`
    UPDATE import_jobs
    SET status = 'failed'
    WHERE status = 'running'
      AND id IN (SELECT job_id FROM import_batches WHERE status = 'failed')
  `);
}

/**
 * Frees any batch whose lease expired without the worker finishing or
 * renewing it. This does NOT try to determine whether the worker actually
 * crashed -- it can't -- it only looks at the clock. A worker that's simply
 * slow will have its batch reclaimed too; that's fine, because commitBatch's
 * fencing check makes a late commit from that worker harmless.
 *
 * A batch that is out of attempts is failed instead of freed. This is what
 * stops a poison page -- one that crashes every worker that touches it, and
 * so never gets a chance to call releaseLease -- from cycling forever.
 *
 * Returns how many batches were taken back (freed or failed).
 */
export async function reapExpiredLeases(db: Database, now: Date = new Date()): Promise<number> {
  return withTransaction(db, async (tx) => {
    const result = await tx.execute(sql`
      UPDATE import_batches
      SET status = CASE WHEN attempts >= ${MAX_ATTEMPTS}
                        THEN 'failed'::import_batch_status
                        ELSE 'pending'::import_batch_status END,
          locked_by = NULL,
          lease_expires_at = NULL
      WHERE status = 'in_progress' AND lease_expires_at < ${now}
      RETURNING id
    `);
    if (result.rows.length > 0) await failJobsWithFailedBatches(tx);
    return result.rows.length;
  });
}
