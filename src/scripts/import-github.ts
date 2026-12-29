/**
 * Imports one repository's issues:  npm run import -- owner/repo
 *
 * Safe to run again: an unfinished job is resumed, and issues that are already
 * stored are left as they are.
 */
import { createHash } from "node:crypto";
import { hostname } from "node:os";
import { and, count, eq, min } from "drizzle-orm";
import Redis from "ioredis";
import { loadEnv } from "../config/env";
import { GitHubRestIssuesClient } from "../importer/github-rest-client";
import { reapExpiredLeases } from "../importer/lease";
import { RateLimitedGitHubClient } from "../importer/rate-limited-client";
import { startImportJob } from "../importer/start-job";
import { processOneBatch } from "../importer/worker";
import { createDatabase, type Database } from "../infra/db/client";
import { importBatches, importJobs, issues, projects } from "../infra/db/schema";
import { RedisTokenBucket } from "../ratelimit/token-bucket";

/**
 * There is no `connections` table yet, so the connection id is derived from the
 * repository name. It has to be the same on every run, or a re-import would
 * write a second set of mappings.
 */
function connectionIdFor(repository: string): string {
  const h = createHash("sha256").update(`github:${repository}`).digest("hex");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-8${h.slice(17, 20)}-${h.slice(20, 32)}`;
}

/** Returns the id of the job to work on: the unfinished one, or a new one. */
async function findOrStartJob(db: Database, repository: string): Promise<{ jobId: string; projectId: string }> {
  await db.insert(projects).values({ identifier: repository, name: repository }).onConflictDoNothing();
  const [project] = await db.select().from(projects).where(eq(projects.identifier, repository));
  const projectId = project!.id;

  const running = await db.select().from(importJobs).where(eq(importJobs.status, "running"));
  // Workers claim ANY pending batch, and a job doesn't record its repository.
  // Working while another repository's job is open would file this
  // repository's issues under that project.
  if (running.some((job) => job.projectId !== projectId)) {
    throw new Error("Another repository has an unfinished import. Run that one to completion first.");
  }
  const jobId = running[0]?.id ?? (await startImportJob(db, projectId, connectionIdFor(repository)));
  return { jobId, projectId };
}

async function main() {
  const repository = (process.argv[2] ?? "").toLowerCase();
  const match = /^([\w.-]+)\/([\w.-]+)$/.exec(repository);
  if (!match) throw new Error("Usage: npm run import -- owner/repo");

  const env = loadEnv();
  const token = process.env.GITHUB_TOKEN;
  const { db, pool } = createDatabase(env);
  const redis = new Redis(env.REDIS_URL);

  try {
    const { jobId, projectId } = await findOrStartJob(db, repository);
    const client = new RateLimitedGitHubClient(
      new GitHubRestIssuesClient({ owner: match[1]!, repo: match[2]!, ...(token ? { token } : {}) }),
      new RedisTokenBucket(redis, { capacity: 5, refillPerSec: 1 }),
      // GitHub's quota belongs to the caller, not the repository.
      "github",
    );
    console.log(`Importing ${repository} ${token ? "with" : "without"} a GitHub token`);

    for (;;) {
      const [job] = await db.select().from(importJobs).where(eq(importJobs.id, jobId));
      if (job!.status !== "running") {
        const [total] = await db.select({ n: count() }).from(issues).where(eq(issues.projectId, projectId));
        console.log(`Job ${job!.status}. ${total!.n} issues stored for ${repository}.`);
        if (job!.status === "failed") process.exitCode = 1;
        return;
      }

      // Frees batches left behind by an earlier run that was interrupted.
      await reapExpiredLeases(db);
      const outcome = await processOneBatch(db, client, {
        workerId: `${hostname()}:${process.pid}`,
        onError: (err) => console.error(err instanceof Error ? err.message : err),
      });
      if (outcome === "committed") console.log("page saved");
      if (outcome !== "idle") continue;

      // Nothing claimable yet: the next batch is backing off, or still leased.
      const [next] = await db
        .select({ at: min(importBatches.notBefore) })
        .from(importBatches)
        .where(and(eq(importBatches.jobId, jobId), eq(importBatches.status, "pending")));
      const waitMs = next?.at ? Math.max(1_000, next.at.getTime() - Date.now()) : 5_000;
      console.log(`waiting ${Math.ceil(waitMs / 1000)}s (Ctrl+C to stop; run again to resume)`);
      await new Promise((resolve) => setTimeout(resolve, waitMs));
    }
  } finally {
    await redis.quit();
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exitCode = 1;
});
