import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { eq } from "drizzle-orm";
import { migrate } from "drizzle-orm/node-postgres/migrator";
import { drizzle } from "drizzle-orm/node-postgres";
import { Pool } from "pg";
import { pageItem } from "../helpers/page-item";
import * as schema from "../../src/infra/db/schema";
import { leaseBatch, MAX_ATTEMPTS, reapExpiredLeases, releaseLease, renewLease } from "../../src/importer/lease";
import { startReaper } from "../../src/importer/reaper";
import { commitBatch, ZombieCommitError } from "../../src/importer/commit-batch";

/**
 * Topic 3: crash recovery. The importer pulls GitHub history page by page
 * ("batches"), with several workers running at once. These tests walk through
 * the failures that design has to survive:
 *
 *   - two workers grabbing the same page          -> SKIP LOCKED
 *   - a worker dying and its page being retried   -> lease + reaper
 *   - a worker that is slow, not dead, committing -> fencing token
 *   - a commit that dies halfway through          -> one transaction
 *
 * Time is controlled by passing `now` into leaseBatch/reapExpiredLeases, so
 * nothing here sleeps for 60 real seconds.
 */
describe("importer: leases, fencing, and atomic commits", () => {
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

  /** Seeds `count` pending batches for one job, seq 1..count. */
  async function seedBatches(count: number) {
    // import_batches.job_id is a real FK now, so every batch needs a real job.
    const [job] = await db.insert(schema.importJobs).values({ projectId }).returning({ id: schema.importJobs.id });
    const jobId = job!.id;
    for (let seq = 1; seq <= count; seq++) {
      await db
        .insert(schema.importBatches)
        .values({ jobId, seq, cursorIn: seq === 1 ? null : `cursor-${seq}`, status: "pending" });
    }
    return jobId;
  }

  async function getBatch(id: string) {
    const [row] = await db.select().from(schema.importBatches).where(eq(schema.importBatches.id, id));
    return row!;
  }

  // ---------------------------------------------------------------------
  // 1. Claiming: two workers must never get the same page.
  // ---------------------------------------------------------------------

  it("gives two concurrent workers two DIFFERENT batches", async () => {
    await seedBatches(2);

    // Fired at the same moment. Without SKIP LOCKED, the second worker's query
    // would block on the first one's row lock and then (after re-checking)
    // find nothing pending -- or worse, a naive SELECT-then-UPDATE would let
    // both read the same 'pending' row and both "win".
    const [a, b] = await Promise.all([leaseBatch(db, "worker-a"), leaseBatch(db, "worker-b")]);

    expect(a).not.toBeNull();
    expect(b).not.toBeNull();
    expect(a!.id).not.toBe(b!.id);
  });

  it("lets exactly ONE of many racing workers claim a single batch", async () => {
    await seedBatches(1);

    const results = await Promise.all(
      Array.from({ length: 8 }, (_, i) => leaseBatch(db, `worker-${i}`)),
    );

    // One winner; everyone else is told "nothing to claim" (null) rather than
    // being handed the same page. This is the property the whole importer
    // leans on: at most one live lease per batch.
    expect(results.filter((r) => r !== null)).toHaveLength(1);
  });

  // ---------------------------------------------------------------------
  // 2. Fencing tokens: the "permission slip" must only ever go up.
  // ---------------------------------------------------------------------

  it("issues strictly increasing fencing tokens, including on a re-lease of the same batch", async () => {
    await seedBatches(1);

    const first = await leaseBatch(db, "worker-a");

    // Worker A "disappears". Time passes beyond the 60s lease, the reaper
    // frees the batch, and worker B claims it.
    const later = new Date(Date.now() + 120_000);
    await reapExpiredLeases(db, later);
    const second = await leaseBatch(db, "worker-b", later);

    expect(second!.id).toBe(first!.id); // same page...
    expect(second!.fencingToken).toBeGreaterThan(first!.fencingToken); // ...newer permission slip
  });

  // ---------------------------------------------------------------------
  // 3. The reaper: it reads the clock, nothing else.
  // ---------------------------------------------------------------------

  it("reaps only batches whose lease has expired", async () => {
    await seedBatches(2);
    const now = new Date();
    const stale = await leaseBatch(db, "worker-a", new Date(now.getTime() - 120_000)); // lease already expired
    const fresh = await leaseBatch(db, "worker-b", now); // lease still valid

    const reaped = await reapExpiredLeases(db, now);

    expect(reaped).toBe(1);
    expect((await getBatch(stale!.id)).status).toBe("pending");
    expect((await getBatch(stale!.id)).lockedBy).toBeNull();
    // A healthy worker's batch must be left alone, or the reaper would be
    // yanking work out from under workers that are doing fine.
    expect((await getBatch(fresh!.id)).status).toBe("in_progress");
  });

  it("recovers from a crash BEFORE commit: nothing was written, so the retry starts clean", async () => {
    await seedBatches(1);
    await leaseBatch(db, "worker-a"); // ...and worker A dies here. No commitBatch call ever happens.

    await reapExpiredLeases(db, new Date(Date.now() + 120_000));
    const retry = await leaseBatch(db, "worker-b", new Date(Date.now() + 120_000));

    // The batch is claimable again and no half-finished state exists.
    expect(retry).not.toBeNull();
    expect(await db.select().from(schema.issues)).toHaveLength(0);
  });

  // ---------------------------------------------------------------------
  // 3b. Heartbeat: a slow-but-healthy worker keeps its batch.
  // ---------------------------------------------------------------------

  it("keeps a batch from being reaped when its worker renews the lease in time", async () => {
    await seedBatches(1);
    const t0 = new Date();
    const leased = await leaseBatch(db, "worker-a", t0); // expires at t0 + 60s

    // 50s in, the worker is still busy, so it heartbeats: expiry moves to t0 + 110s.
    const renewed = await renewLease(db, leased!, new Date(t0.getTime() + 50_000));
    expect(renewed).toBe(true);

    // At t0 + 90s the ORIGINAL lease would be long dead, but the renewed one isn't.
    expect(await reapExpiredLeases(db, new Date(t0.getTime() + 90_000))).toBe(0);
    expect((await getBatch(leased!.id)).status).toBe("in_progress");
  });

  it("refuses a renewal from a worker whose batch was re-leased, and leaves the new owner's lease alone", async () => {
    await seedBatches(1);
    const zombie = await leaseBatch(db, "worker-a");
    const later = new Date(Date.now() + 120_000);
    await reapExpiredLeases(db, later);
    const owner = await leaseBatch(db, "worker-b", later);
    const ownerExpiry = (await getBatch(owner!.id)).leaseExpiresAt;

    // The zombie's heartbeat must fail (so it knows to stop) AND must not
    // touch the row -- otherwise it would stretch B's lease behind B's back.
    expect(await renewLease(db, zombie!, later)).toBe(false);
    expect((await getBatch(owner!.id)).leaseExpiresAt).toEqual(ownerExpiry);
  });

  it("refuses a renewal after the reaper freed the batch, even before anyone re-leases it", async () => {
    await seedBatches(1);
    const leased = await leaseBatch(db, "worker-a");
    await reapExpiredLeases(db, new Date(Date.now() + 120_000)); // back to pending; token unchanged

    // The fencing token still matches here, so only the status check catches this.
    expect(await renewLease(db, leased!)).toBe(false);
    expect((await getBatch(leased!.id)).status).toBe("pending");
  });

  it("lets a late heartbeat rescue a lease that expired but was not yet reaped", async () => {
    await seedBatches(1);
    const t0 = new Date();
    const leased = await leaseBatch(db, "worker-a", t0);

    // Lease expired at t0 + 60s, reaper hasn't run yet, worker heartbeats at t0 + 70s.
    expect(await renewLease(db, leased!, new Date(t0.getTime() + 70_000))).toBe(true);
    expect(await reapExpiredLeases(db, new Date(t0.getTime() + 80_000))).toBe(0);
  });

  // ---------------------------------------------------------------------
  // 3c. Releasing early, backoff, and giving up.
  // ---------------------------------------------------------------------

  async function jobStatusOf(jobId: string) {
    const [job] = await db.select().from(schema.importJobs).where(eq(schema.importJobs.id, jobId));
    return job!.status;
  }

  it("counts every lease as an attempt", async () => {
    await seedBatches(1);
    const first = await leaseBatch(db, "worker-a");
    await reapExpiredLeases(db, new Date(Date.now() + 120_000));
    const second = await leaseBatch(db, "worker-b", new Date(Date.now() + 120_000));

    // Counted at lease time, so a worker that crashes without recording
    // anything still uses up an attempt.
    expect([first!.attempts, second!.attempts]).toEqual([1, 2]);
  });

  it("hides a released batch from leaseBatch until its not_before time", async () => {
    await seedBatches(1);
    const t0 = new Date();
    const leased = await leaseBatch(db, "worker-a", t0);

    expect(await releaseLease(db, leased!, { delayMs: 10_000, now: t0 })).toBe("released");

    expect(await leaseBatch(db, "worker-b", new Date(t0.getTime() + 5_000))).toBeNull(); // still backing off
    const retry = await leaseBatch(db, "worker-b", new Date(t0.getTime() + 10_000)); // delay elapsed
    expect(retry?.id).toBe(leased!.id);
  });

  it("refuses a release from a worker whose batch was taken over, and leaves the new owner's claim alone", async () => {
    await seedBatches(1);
    const zombie = await leaseBatch(db, "worker-a");
    const later = new Date(Date.now() + 120_000);
    await reapExpiredLeases(db, later);
    const owner = await leaseBatch(db, "worker-b", later);

    // The zombie fails late and tries to hand the batch back. If this worked,
    // worker-b's healthy batch would flip to pending and a third worker could
    // claim it -- two live workers on one page.
    expect(await releaseLease(db, zombie!, { delayMs: 1_000 })).toBe("lost");

    const row = await getBatch(owner!.id);
    expect(row).toMatchObject({ status: "in_progress", lockedBy: "worker-b", fencingToken: owner!.fencingToken });
    expect(await leaseBatch(db, "worker-c")).toBeNull();
  });

  it("hands the attempt back on a refunded release", async () => {
    await seedBatches(1);
    const leased = await leaseBatch(db, "worker-a");
    await releaseLease(db, leased!, { delayMs: 1_000, refundAttempt: true });
    expect((await getBatch(leased!.id)).attempts).toBe(0);
  });

  it("fails the batch and its job when a release finds no attempts left", async () => {
    const jobId = await seedBatches(1);
    await pool.query("UPDATE import_batches SET attempts = $1", [MAX_ATTEMPTS - 1]);
    const leased = await leaseBatch(db, "worker-a"); // this lease is attempt number MAX

    expect(await releaseLease(db, leased!, { delayMs: 1_000 })).toBe("failed");

    expect((await getBatch(leased!.id)).status).toBe("failed");
    expect(await jobStatusOf(jobId)).toBe("failed");
    expect(await leaseBatch(db, "worker-b")).toBeNull();
  });

  it("makes the reaper fail a poison batch instead of re-freeing it forever", async () => {
    const jobId = await seedBatches(1);
    await pool.query("UPDATE import_batches SET attempts = $1", [MAX_ATTEMPTS - 1]);
    const leased = await leaseBatch(db, "worker-a"); // attempt MAX; the worker then crashes, saying nothing

    await reapExpiredLeases(db, new Date(Date.now() + 120_000));

    // Not 'pending': a batch that kills every worker must not cycle forever.
    expect((await getBatch(leased!.id)).status).toBe("failed");
    expect(await jobStatusOf(jobId)).toBe("failed");
  });

  it("frees crashed workers' batches automatically when the reaper loop is running", async () => {
    await seedBatches(1);
    const leased = await leaseBatch(db, "worker-a", new Date(Date.now() - 120_000)); // lease already expired

    const reaper = startReaper(db, { intervalMs: 20 });
    try {
      // Poll rather than sleep a fixed time, so the test isn't timing-fragile.
      for (let i = 0; i < 100 && (await getBatch(leased!.id)).status !== "pending"; i++) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    } finally {
      await reaper.stop();
    }

    expect((await getBatch(leased!.id)).status).toBe("pending");
  });

  // ---------------------------------------------------------------------
  // 4. The zombie: slow, not dead. This is the test that justifies fencing.
  // ---------------------------------------------------------------------

  it("rejects and fully rolls back a commit from a worker whose lease was taken over", async () => {
    const jobId = await seedBatches(1);

    // Timeline:
    //   A leases (token N) -> A stalls (GC pause, slow network, whatever)
    //   -> lease expires -> reaper frees it -> B leases (token N+1)
    //   -> A wakes up and tries to commit with its old token N.
    const zombie = await leaseBatch(db, "worker-a");
    const later = new Date(Date.now() + 120_000);
    await reapExpiredLeases(db, later);
    const owner = await leaseBatch(db, "worker-b", later);

    const zombiePage = {
      items: [pageItem(1, "from the zombie")],
      nextCursor: "cursor-from-zombie", // would queue a bogus next batch if it leaked through
    };

    // Note the batch ID is identical for both workers. If the commit were
    // gated on id alone, A would sail through. Only the token tells them apart.
    await expect(commitBatch(db, zombie!, projectId, zombiePage)).rejects.toBeInstanceOf(ZombieCommitError);

    // Everything the zombie's transaction did must have been undone:
    expect(await db.select().from(schema.issues)).toHaveLength(0); // its item writes
    const batches = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(batches).toHaveLength(1); // its queued "next batch"
    expect(batches[0]!.status).toBe("in_progress"); // still B's to finish
    expect(batches[0]!.fencingToken).toBe(owner!.fencingToken);
    expect(batches[0]!.lockedBy).toBe("worker-b");

    // And the rightful owner is unaffected: its commit goes through.
    await commitBatch(db, owner!, projectId, {
      items: [pageItem(1, "from the owner")],
      nextCursor: null,
    });
    const [issue] = await db.select().from(schema.issues);
    expect(issue?.title).toBe("from the owner");
    expect((await getBatch(owner!.id)).status).toBe("completed");
  });

  // ---------------------------------------------------------------------
  // 5. Atomicity: a commit that dies halfway leaves no trace.
  // ---------------------------------------------------------------------

  it("rolls back earlier writes when a later item in the same page fails", async () => {
    await seedBatches(1);
    const leased = await leaseBatch(db, "worker-a");

    // Second item has a null title, violating NOT NULL -- simulating a crash
    // in the middle of the page after item 1 was already inserted.
    const badPage = {
      items: [
        pageItem(1, "fine"),
        { ...pageItem(2, "bad"), title: null as unknown as string },
      ],
      nextCursor: "cursor-2",
    };

    await expect(commitBatch(db, leased!, projectId, badPage)).rejects.toThrow();

    // "completed" must be impossible without ALL the entity writes, and the
    // reverse too: item 1 must not survive without the batch being completed.
    expect(await db.select().from(schema.issues)).toHaveLength(0);
    expect((await getBatch(leased!.id)).status).toBe("in_progress");
  });

  // ---------------------------------------------------------------------
  // 6. Happy path, and retries being harmless.
  // ---------------------------------------------------------------------

  it("commits a page, queues the next one, and marks the batch completed", async () => {
    const jobId = await seedBatches(1);
    const leased = await leaseBatch(db, "worker-a");

    await commitBatch(db, leased!, projectId, {
      items: [
        pageItem(1, "one"),
        pageItem(2, "two"),
      ],
      nextCursor: "cursor-2",
    });

    expect(await db.select().from(schema.issues)).toHaveLength(2);
    expect((await db.select().from(schema.issues)).map((i) => i.body).sort()).toEqual(["body of one", "body of two"]);
    expect(await getBatch(leased!.id)).toMatchObject({ status: "completed", itemCount: 2 });

    const next = (await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId))).find(
      (b) => b.seq === 2,
    );
    expect(next).toMatchObject({ status: "pending", cursorIn: "cursor-2" });
  });

  it("does not queue another batch after the last page", async () => {
    const jobId = await seedBatches(1);
    const leased = await leaseBatch(db, "worker-a");

    await commitBatch(db, leased!, projectId, { items: [pageItem(1, "only")], nextCursor: null });

    const batches = await db.select().from(schema.importBatches).where(eq(schema.importBatches.jobId, jobId));
    expect(batches).toHaveLength(1);
  });

  it("is idempotent when a re-leased batch re-imports items an earlier attempt already saved", async () => {
    await seedBatches(1);
    // Simulate items that already exist (e.g. from the Topic 1 webhook path
    // or an earlier import run) with the same (project, sequenceId).
    await db.insert(schema.issues).values({ projectId, sequenceId: 1, title: "already here" });

    const leased = await leaseBatch(db, "worker-a");
    await commitBatch(db, leased!, projectId, { items: [pageItem(1, "re-imported")], nextCursor: null });

    // ON CONFLICT DO NOTHING: no duplicate, no crash, batch still completes.
    // This is Topic 1 doing its job inside Topic 3.
    const issues = await db.select().from(schema.issues);
    expect(issues).toHaveLength(1);
    expect((await getBatch(leased!.id)).status).toBe("completed");
  });
});
