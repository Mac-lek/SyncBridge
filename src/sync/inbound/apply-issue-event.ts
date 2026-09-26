import { eq, and, lt } from "drizzle-orm";
import type { Database } from "../../infra/db/client";
import { withTransaction } from "../../infra/db/client";
import { externalMappings, issues, processedEvents } from "../../infra/db/schema";

export interface IssueEvent {
  idempotencyKey: string; // e.g. "github:<X-GitHub-Delivery>"
  connectionId: string;
  externalId: string; // GitHub's node_id for the issue
  projectId: string;
  sequenceId: number;
  title: string;
  body: string | null;
  externalUpdatedAt: Date; // GitHub's issue.updated_at -- when the edit actually happened, not when we received it
}

export type ApplyResult =
  | { outcome: "applied"; issueId: string }
  | { outcome: "duplicate_skipped" }
  | { outcome: "stale_skipped" };

/**
 * Applies one inbound GitHub issue event exactly once, no matter how many
 * times the caller retries delivery of the same event.
 *
 * The two moves that make this safe:
 *
 * 1. The idempotency-key insert and the domain write happen in ONE transaction.
 *    If the process crashes between them, Postgres rolls the whole thing back,
 *    so a retry sees a clean slate and simply does the work (no half-applied
 *    state, no "duplicate" false positive).
 *
 * 2. The key insert uses ON CONFLICT DO NOTHING against processedEvents'
 *    primary key. If two workers race on the exact same event, only one
 *    INSERT can win -- Postgres serializes it for us. The loser sees 0 rows
 *    inserted and bails out *before* touching any domain table, so there's
 *    no duplicate issue and no lost update.
 *
 * A third move handles a *different* problem: two DISTINCT events for the
 * same issue (different idempotency keys, so #2 doesn't catch this) arriving
 * out of order -- e.g. update(t2) processed before update(t1). Delivery
 * order isn't trustworthy (retries, multiple workers, GitHub's own queue),
 * so instead of trusting "whatever arrived last," we trust GitHub's own
 * updated_at timestamp via a conditional UPDATE:
 *
 *   UPDATE external_mappings SET external_updated_at = $t
 *   WHERE id = $mapping AND external_updated_at < $t
 *
 * If $t isn't newer than what's already recorded, 0 rows update and we skip
 * the write entirely -- the stale event never touches the issues table.
 * This is the same pattern as #2: the guarantee is a WHERE clause Postgres
 * evaluates atomically, not an if-check in application code that could race.
 */
export async function applyIssueEvent(db: Database, event: IssueEvent): Promise<ApplyResult> {
  return withTransaction(db, async (tx) => {
    const inserted = await tx
      .insert(processedEvents)
      .values({ idempotencyKey: event.idempotencyKey, result: { entityType: "issue", externalId: event.externalId } })
      .onConflictDoNothing()
      .returning({ idempotencyKey: processedEvents.idempotencyKey });

    if (inserted.length === 0) {
      // Someone (maybe us, on a previous attempt; maybe a concurrent worker)
      // already committed this exact event. Nothing left to do.
      return { outcome: "duplicate_skipped" };
    }

    const [mapping] = await tx
      .select()
      .from(externalMappings)
      .where(
        and(
          eq(externalMappings.connectionId, event.connectionId),
          eq(externalMappings.entityType, "issue"),
          eq(externalMappings.externalId, event.externalId),
        ),
      );

    if (mapping) {
      const advanced = await tx
        .update(externalMappings)
        .set({ externalUpdatedAt: event.externalUpdatedAt })
        .where(and(eq(externalMappings.id, mapping.id), lt(externalMappings.externalUpdatedAt, event.externalUpdatedAt)))
        .returning({ id: externalMappings.id });

      if (advanced.length === 0) {
        // This event is older than the state we already have -- e.g.
        // update(t1) arriving after update(t2) already applied. Applying it
        // would silently revert the issue to stale content, so we drop it.
        return { outcome: "stale_skipped" };
      }

      await tx
        .update(issues)
        .set({ title: event.title, body: event.body, updatedAt: new Date() })
        .where(eq(issues.id, mapping.internalId));
      return { outcome: "applied", issueId: mapping.internalId };
    }

    const [issue] = await tx
      .insert(issues)
      .values({
        projectId: event.projectId,
        sequenceId: event.sequenceId,
        title: event.title,
        body: event.body,
      })
      .returning({ id: issues.id });

    if (!issue) {
      throw new Error("Insert into issues returned no row");
    }

    await tx.insert(externalMappings).values({
      connectionId: event.connectionId,
      entityType: "issue",
      externalId: event.externalId,
      internalId: issue.id,
      externalUpdatedAt: event.externalUpdatedAt,
    });

    return { outcome: "applied", issueId: issue.id };
  });
}
