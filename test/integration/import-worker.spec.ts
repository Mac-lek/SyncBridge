import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { eq } from "drizzle-orm";
import { migrate } from "drizzle-orm/node-postgres/migrator";
import { drizzle } from "drizzle-orm/node-postgres";
import { Pool } from "pg";
import { CONNECTION_ID, pageItem } from "../helpers/page-item";
import * as schema from "../../src/infra/db/schema";
import type { Page } from "../../src/importer/commit-batch";
import { RateLimitedError, type GitHubIssuesClient } from "../../src/importer/github-client";
import { leaseBatch, MAX_ATTEMPTS, reapExpiredLeases, releaseLease } from "../../src/importer/lease";
import { applyIssueEvent } from "../../src/sync/inbound/apply-issue-event";
import { startImportJob } from "../../src/importer/start-job";
import { processOneBatch, runWorker } from "../../src/importer/worker";

/**
 * The importer end to end: job -> batches -> workers -> issues. The unit
 * tests in importer.spec.ts prove each safety mechanism alone; these prove
 * the worker loop actually wires them together, using a fake GitHub client
 * so slow and failing fetches are deterministic.
 */
describe("import worker", () => {
  let container: StartedPostgreSqlContainer;
  let pool: Pool;
  let db: ReturnType<typeof drizzle<typeof schema>>;
  let projectId: string;

  beforeAll(async () => {
    container = await new PostgreSqlContainer("pgvector/pgvector:pg16").start();
    pool = new Pool({ connectionString: container.getConnectionUri() });
    db = drizzle(pool, { schema });
    await migrate(db, { migrationsFolder: "./src/infra/db/migrations" });
  }, 60_000);

  afterAll(async () => {
    await pool.end();
    await container.stop();
  });

  beforeEach(async () => {
    await pool.query("TRUNCATE TABLE external_mappings, import_batches, import_jobs, issues, projects RESTART IDENTITY CASCADE");
    const [project] = await db
      .insert(schema.projects)
      .values({ identifier: "SYNC", name: "SyncBridge" })
      .returning({ id: schema.projects.id });
    projectId = project!.id;
  });

  /**
   * A fake GitHub with `pageCount` pages of `perPage` issues each. Cursors
   * are "p1", "p2", ...; page i's nextCursor is the next cursor, null on the
   * last page. `hooks.beforeReturn` lets a test misbehave mid-fetch.
   */
  function fakeGitHub(
    pageCount: number,
    perPage = 2,
    hooks: { beforeReturn?: (pageIndex: number) => Promise<void> } = {},
  ): GitHubIssuesClient {
    return {
      async fetchPage(cursor) {
        const index = cursor === null ? 0 : Number(cursor.slice(1));
        await hooks.beforeReturn?.(index);
        const page: Page = {
          items: Array.from({ length: perPage }, (_, i) =>
            pageItem(index * perPage + i + 1, `issue ${index * perPage + i + 1}`),
          ),
          nextCursor: index + 1 < pageCount ? `p${index + 1}` : null,
        };
        return page;
      },
    };
  }

  async function jobStatus(jobId: string) {
    const [job] = await db.select().from(schema.importJobs).where(eq(schema.importJobs.id, jobId));
    return job!.status;
  }

  it("imports every page of a job and marks the job completed", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);

    const committed = await runWorker(db, fakeGitHub(3), { workerId: "worker-a" });

    expect(committed).toBe(3);
    expect(await db.select().from(schema.issues)).toHaveLength(6); // 3 pages x 2 issues
    expect(await jobStatus(jobId)).toBe("completed");
  });

  it("keeps the job 'running' until the LAST page commits", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);

    // Process just the first of three pages.
    expect(await processOneBatch(db, fakeGitHub(3), { workerId: "worker-a" })).toBe("committed");

    // More pages are queued, so the job must not claim to be done.
    expect(await jobStatus(jobId)).toBe("running");
  });

  it("imports each page exactly once when two workers share one job", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);
    const client = fakeGitHub(5);

    // Pages in ONE job form a chain (page N+1 doesn't exist until page N
    // commits), so the workers mostly take turns -- and one may see "nothing
    // to claim" and exit while the other is mid-page. What must hold is the
    // total: every page committed once, no duplicates, none missing.
    const [a, b] = await Promise.all([
      runWorker(db, client, { workerId: "worker-a" }),
      runWorker(db, client, { workerId: "worker-b" }),
    ]);

    expect(a + b).toBe(5);
    expect(await db.select().from(schema.issues)).toHaveLength(10);
    expect(await jobStatus(jobId)).toBe("completed");
  });

  it("runs separate jobs in parallel without mixing them up", async () => {
    const jobA = await startImportJob(db, projectId, CONNECTION_ID);
    const jobB = await startImportJob(db, projectId, CONNECTION_ID);
    // Both jobs write to the same project with sequenceIds 1.., so the second
    // job's issues conflict and are skipped (ON CONFLICT DO NOTHING). We only
    // assert that both jobs finish and neither crashes.
    const client = fakeGitHub(2);

    await Promise.all([
      runWorker(db, client, { workerId: "worker-a" }),
      runWorker(db, client, { workerId: "worker-b" }),
    ]);

    expect(await jobStatus(jobA)).toBe("completed");
    expect(await jobStatus(jobB)).toBe("completed");
  });

  /** Skips the backoff wait: makes every pending batch claimable right now. */
  async function endBackoff() {
    await pool.query("UPDATE import_batches SET not_before = NULL");
  }

  it("releases a batch whose fetch failed, with a backoff delay, and leaves nothing half-written", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);
    const failing: GitHubIssuesClient = {
      fetchPage: async () => {
        throw new Error("GitHub 502");
      },
    };
    const seen: unknown[] = [];

    const outcome = await processOneBatch(db, failing, { workerId: "worker-a", onError: (e) => seen.push(e) });

    // The worker did NOT sit on the lease: it gave the batch straight back.
    expect(outcome).toBe("released");
    expect(seen).toHaveLength(1); // and the failure was reported, not swallowed
    const [batch] = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(batch).toMatchObject({ status: "pending", attempts: 1, lockedBy: null, retryReason: "error" });
    // First retry: ceiling 1s, half guaranteed => between 500ms and 1000ms out.
    const delay = batch!.notBefore!.getTime() - Date.now();
    expect(delay).toBeGreaterThan(300);
    expect(delay).toBeLessThanOrEqual(1_000);
    expect(await db.select().from(schema.issues)).toHaveLength(0);

    // While it's backing off, no worker can claim it -- no hammering.
    expect(await processOneBatch(db, fakeGitHub(2), { workerId: "worker-b" })).toBe("idle");

    // Once the delay has passed, a healthy worker finishes the whole job.
    await endBackoff();
    expect(await runWorker(db, fakeGitHub(2), { workerId: "worker-b" })).toBe(2);
    expect(await jobStatus(jobId)).toBe("completed");
  });

  it("waits as long as GitHub said on a rate-limit error, and does not count it against the batch", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);
    const limited: GitHubIssuesClient = {
      fetchPage: async () => {
        throw new RateLimitedError(30_000);
      },
    };

    expect(await processOneBatch(db, limited, { workerId: "worker-a" })).toBe("released");

    const [batch] = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(batch?.attempts).toBe(0); // refunded: slowing down says nothing about the page
    expect(batch?.retryReason).toBe("rate_limited"); // distinguishable from an error backoff
    const delay = batch!.notBefore!.getTime() - Date.now();
    expect(delay).toBeGreaterThan(29_000); // exactly GitHub's number, no backoff formula
    expect(delay).toBeLessThanOrEqual(30_000);
  });

  it("clears the retry reason when the batch is leased again, and records none when it gives up", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);
    const failing: GitHubIssuesClient = {
      fetchPage: async () => {
        throw new Error("GitHub 502");
      },
    };

    await processOneBatch(db, failing, { workerId: "worker-a" });
    await endBackoff();

    // Leased again (and held by a worker that never finishes): the old reason
    // must not describe a batch that is running right now.
    const leased = await leaseBatch(db, "worker-b");
    expect(leased).not.toBeNull();
    const [running] = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(running).toMatchObject({ status: "in_progress", retryReason: null, notBefore: null });

    // Exhausted: failed batches have no "retrying" story to tell.
    await db.update(schema.importBatches).set({ attempts: MAX_ATTEMPTS - 1 });
    await releaseLease(db, { ...leased!, attempts: MAX_ATTEMPTS }, { delayMs: 1_000 });
    const [failed] = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(failed).toMatchObject({ status: "failed", retryReason: null, notBefore: null });
  });

  it("gives up on a batch that keeps failing, and fails its job instead of retrying forever", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);
    const failing: GitHubIssuesClient = {
      fetchPage: async () => {
        throw new Error("poison page");
      },
    };

    const outcomes: string[] = [];
    for (let i = 0; i < MAX_ATTEMPTS; i++) {
      outcomes.push(await processOneBatch(db, failing, { workerId: "worker-a" }));
      await endBackoff();
    }

    expect(outcomes).toEqual([...Array(MAX_ATTEMPTS - 1).fill("released"), "failed"]);
    const [batch] = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(batch?.status).toBe("failed");
    expect(await jobStatus(jobId)).toBe("failed"); // not stuck at 'running'
    expect(await processOneBatch(db, fakeGitHub(1), { workerId: "worker-b" })).toBe("idle"); // nothing to retry
  });

  it("notices via its heartbeat that the batch was taken over, and discards its page", async () => {
    const jobId = await startImportJob(db, projectId, CONNECTION_ID);

    // While worker-a is "stuck" mid-fetch, its lease expires and worker-b
    // takes the batch. This is the slow-not-dead worker from importer.spec.ts,
    // but now driven through the real loop.
    const slow = fakeGitHub(1, 2, {
      beforeReturn: async () => {
        await reapExpiredLeases(db, new Date(Date.now() + 120_000));
        await leaseBatch(db, "worker-b");
        await new Promise((resolve) => setTimeout(resolve, 100)); // let a few heartbeats fire
      },
    });

    const outcome = await processOneBatch(db, slow, { workerId: "worker-a", heartbeatMs: 20 });

    expect(outcome).toBe("lost_lease");
    expect(await db.select().from(schema.issues)).toHaveLength(0); // nothing leaked
    expect(await jobStatus(jobId)).toBe("running"); // and the job wasn't falsely completed

    const [batch] = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(batch?.lockedBy).toBe("worker-b"); // worker-b's claim is untouched
  });

  describe("external mappings", () => {
    const mappings = () => db.select().from(schema.externalMappings);

    it("writes a mapping for every imported issue, with its GitHub id, URL and updated_at", async () => {
      await startImportJob(db, projectId, CONNECTION_ID);
      await runWorker(db, fakeGitHub(1, 2), { workerId: "worker-a" });

      const rows = await mappings();
      expect(rows).toHaveLength(2);
      expect(rows.find((r) => r.externalId === "gh-issue-1")).toMatchObject({
        connectionId: CONNECTION_ID,
        entityType: "issue",
        externalUrl: "https://github.com/acme/repo/issues/1",
        externalUpdatedAt: new Date("2026-01-01T00:00:00Z"),
      });
    });

    it("importing the same page twice adds no second issue and no second mapping", async () => {
      await startImportJob(db, projectId, CONNECTION_ID);
      await runWorker(db, fakeGitHub(1, 2), { workerId: "worker-a" });
      await startImportJob(db, projectId, CONNECTION_ID);
      await runWorker(db, fakeGitHub(1, 2), { workerId: "worker-a" });

      expect(await db.select().from(schema.issues)).toHaveLength(2);
      expect(await mappings()).toHaveLength(2);
    });

    it("a webhook event for an imported issue updates it instead of creating a copy", async () => {
      await startImportJob(db, projectId, CONNECTION_ID);
      await runWorker(db, fakeGitHub(1, 1), { workerId: "worker-a" }); // issue 1, updated 2026-01-01

      const result = await applyIssueEvent(db, {
        idempotencyKey: "github:evt-1",
        connectionId: CONNECTION_ID,
        externalId: "gh-issue-1",
        projectId,
        sequenceId: 1,
        title: "edited on GitHub",
        body: null,
        externalUpdatedAt: new Date("2026-02-01T00:00:00Z"),
      });

      expect(result.outcome).toBe("applied");
      const issues = await db.select().from(schema.issues);
      expect(issues).toHaveLength(1);
      expect(issues[0]?.title).toBe("edited on GitHub");
    });

    it("an event older than the import is dropped as stale", async () => {
      await startImportJob(db, projectId, CONNECTION_ID);
      await runWorker(db, fakeGitHub(1, 1), { workerId: "worker-a" }); // seeds updated_at = 2026-01-01

      const result = await applyIssueEvent(db, {
        idempotencyKey: "github:evt-old",
        connectionId: CONNECTION_ID,
        externalId: "gh-issue-1",
        projectId,
        sequenceId: 1,
        title: "an older edit",
        body: null,
        externalUpdatedAt: new Date("2025-12-01T00:00:00Z"),
      });

      expect(result.outcome).toBe("stale_skipped");
      expect((await db.select().from(schema.issues))[0]?.title).toBe("issue 1");
    });

    it("keeps a newer webhook-written mapping when the historical page arrives later", async () => {
      // The webhook got there first, with data newer than the page will carry.
      await applyIssueEvent(db, {
        idempotencyKey: "github:evt-early",
        connectionId: CONNECTION_ID,
        externalId: "gh-issue-1",
        projectId,
        sequenceId: 1,
        title: "live title",
        body: null,
        externalUpdatedAt: new Date("2026-03-01T00:00:00Z"),
      });

      await startImportJob(db, projectId, CONNECTION_ID);
      await runWorker(db, fakeGitHub(1, 1), { workerId: "worker-a" });

      const rows = await mappings();
      expect(rows).toHaveLength(1);
      expect(rows[0]?.externalUpdatedAt).toEqual(new Date("2026-03-01T00:00:00Z"));
      expect((await db.select().from(schema.issues))[0]?.title).toBe("live title");
    });

    it("backfills the mapping for an issue that already exists without one", async () => {
      await db.insert(schema.issues).values({ projectId, sequenceId: 1, title: "imported before mappings existed" });

      await startImportJob(db, projectId, CONNECTION_ID);
      await runWorker(db, fakeGitHub(1, 1), { workerId: "worker-a" });

      expect(await db.select().from(schema.issues)).toHaveLength(1);
      expect(await mappings()).toHaveLength(1);
    });
  });
});
