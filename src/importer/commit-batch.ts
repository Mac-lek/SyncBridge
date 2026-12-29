import { and, eq } from "drizzle-orm";
import type { Database } from "../infra/db/client";
import { withTransaction } from "../infra/db/client";
import { externalMappings, importBatches, importJobs, issues } from "../infra/db/schema";
import type { LeasedBatch } from "./lease";

export class ZombieCommitError extends Error {}

export interface PageItem {
  sequenceId: number;
  title: string;
  body: string | null;
  externalId: string; // GitHub's node_id; the same identity inbound events use
  externalUrl: string; // GitHub's html_url
  /** GitHub's updated_at for this issue: seeds the monotonic guard (see below). */
  externalUpdatedAt: Date;
}

export interface Page {
  items: PageItem[];
  nextCursor: string | null; // null => this was the last page
}

/**
 * Commits one leased batch's work: writes the entities it fetched, queues up
 * the next page (if there is one), and flips this batch to 'completed' --
 * all in ONE transaction, and all gated by the fencing token the worker was
 * leased with.
 *
 * Why one transaction: `status = 'completed'` is only meaningful if it's
 * physically impossible for it to commit without the entity writes also
 * having committed. They rise and fall together.
 *
 * How the fencing check works: if another worker re-leased this same batch
 * (because the reaper decided our lease looked expired), fencingToken on the
 * row has moved on, and our UPDATE ... WHERE fencing_token = $ours matches
 * zero rows. Throwing here rolls back everything this transaction did -- the
 * entity writes, the next-batch insert, all of it. A zombie worker's
 * "success" is completely invisible to the rest of the system.
 *
 * Why it is the last statement here: not for correctness -- an UPDATE takes a
 * row lock held until COMMIT, so once it matches, nobody can re-lease the
 * batch under us, and it would be just as safe first. Running it last just
 * means a zombie does its (soon to be rolled back) writes before failing;
 * running it first would let a zombie fail fast. Either order is safe.
 */
export async function commitBatch(db: Database, batch: LeasedBatch, projectId: string, page: Page): Promise<void> {
  await withTransaction(db, async (tx) => {
    const [job] = await tx
      .select({ connectionId: importJobs.connectionId })
      .from(importJobs)
      .where(eq(importJobs.id, batch.jobId));

    for (const item of page.items) {
      // DO NOTHING, not DO UPDATE: if the issue already exists, something else
      // (a live webhook event, an earlier run) may hold newer data than this
      // historical page. The import never overwrites.
      const [created] = await tx
        .insert(issues)
        .values({ projectId, sequenceId: item.sequenceId, title: item.title, body: item.body })
        .onConflictDoNothing()
        .returning({ id: issues.id });

      // Without a mapping, this issue is invisible to the sync side: an inbound
      // event for it would not find a mapping and would try to INSERT a second
      // copy. So the mapping is written in the same transaction as the issue.
      // Jobs from before connection_id existed have none to write.
      if (!job?.connectionId) continue;

      // Conflict: the issue was already there. Find it, so a missing mapping
      // is backfilled.
      const issueId =
        created?.id ??
        (
          await tx
            .select({ id: issues.id })
            .from(issues)
            .where(and(eq(issues.projectId, projectId), eq(issues.sequenceId, item.sequenceId)))
        )[0]!.id;

      // DO NOTHING again: if a webhook already mapped this issue, its
      // external_updated_at may be newer than this page's. Keeping the
      // existing row is what keeps the monotonic guard intact.
      await tx
        .insert(externalMappings)
        .values({
          connectionId: job.connectionId,
          entityType: "issue",
          externalId: item.externalId,
          internalId: issueId,
          externalUpdatedAt: item.externalUpdatedAt,
          externalUrl: item.externalUrl,
        })
        .onConflictDoNothing();
    }

    if (page.nextCursor !== null) {
      // ON CONFLICT here is a second, independent safety net: even if the
      // fencing check below were somehow skipped, two workers racing to
      // insert the same (jobId, seq+1) row can't both succeed.
      await tx
        .insert(importBatches)
        .values({ jobId: batch.jobId, seq: batch.seq + 1, cursorIn: page.nextCursor, status: "pending" })
        .onConflictDoNothing();
    }

    if (page.nextCursor === null) {
      // Last page: the job finishes in the SAME transaction as the page's data.
      // If this were a separate step after commit, a crash in between would
      // leave a job stuck at 'running' forever with nothing left to do.
      // Because it's inside the fenced transaction, a zombie's rollback also
      // un-completes the job, so it can't be marked done by a worker that
      // lost the batch.
      await tx.update(importJobs).set({ status: "completed" }).where(eq(importJobs.id, batch.jobId));
    }

    const committed = await tx
      .update(importBatches)
      .set({ status: "completed", itemCount: page.items.length })
      .where(and(eq(importBatches.id, batch.id), eq(importBatches.fencingToken, batch.fencingToken)))
      .returning({ id: importBatches.id });

    if (committed.length === 0) {
      throw new ZombieCommitError(
        `batch ${batch.id} was reclaimed by another worker (fencing token mismatch) -- discarding this commit`,
      );
    }
  });
}
