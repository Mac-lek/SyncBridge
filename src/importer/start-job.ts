import type { Database } from "../infra/db/client";
import { withTransaction } from "../infra/db/client";
import { importBatches, importJobs } from "../infra/db/schema";

/**
 * Creates a job and its first batch in one transaction, so a job can never
 * exist with nothing for a worker to claim. Returns the job id.
 */
export async function startImportJob(db: Database, projectId: string, connectionId: string): Promise<string> {
  return withTransaction(db, async (tx) => {
    const [job] = await tx.insert(importJobs).values({ projectId, connectionId }).returning({ id: importJobs.id });
    await tx.insert(importBatches).values({ jobId: job!.id, seq: 1, cursorIn: null, status: "pending" });
    return job!.id;
  });
}
