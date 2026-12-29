import { randomUUID } from "node:crypto";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { migrate } from "drizzle-orm/node-postgres/migrator";
import { drizzle } from "drizzle-orm/node-postgres";
import { Pool } from "pg";
import * as schema from "../../src/infra/db/schema";
import { applyIssueEvent, type IssueEvent } from "../../src/sync/inbound/apply-issue-event";

/**
 * Topic 2: out-of-order events. Two DISTINCT events (different idempotency
 * keys) for the same issue can arrive in the wrong order -- retries, jitter,
 * multiple worker replicas. These tests prove that "processed later" never
 * wins over "happened later": GitHub's own updated_at timestamp decides,
 * not arrival order.
 */
describe("applyIssueEvent out-of-order handling", () => {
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
    await pool.query(
      "TRUNCATE TABLE processed_events, external_mappings, issues, projects RESTART IDENTITY CASCADE",
    );
    const [project] = await db
      .insert(schema.projects)
      .values({ identifier: "SYNC", name: "SyncBridge" })
      .returning({ id: schema.projects.id });
    projectId = project!.id;
  });

  const connectionId = randomUUID();

  function makeEvent(overrides: Partial<IssueEvent> = {}): IssueEvent {
    return {
      idempotencyKey: `github:${randomUUID()}`,
      connectionId,
      externalId: "gh-issue-42",
      projectId,
      sequenceId: 42,
      title: "t0 title",
      body: null,
      externalUpdatedAt: new Date("2026-01-01T00:00:00Z"),
      ...overrides,
    };
  }

  it("applies events in order without dropping anything", async () => {
    const t1 = new Date("2026-01-01T00:00:01Z");
    const t2 = new Date("2026-01-01T00:00:02Z");

    await applyIssueEvent(db, makeEvent({ title: "created", externalUpdatedAt: t1 }));
    const second = await applyIssueEvent(db, makeEvent({ title: "edited once", externalUpdatedAt: t2 }));
    expect(second.outcome).toBe("applied");

    const [issue] = await db.select().from(schema.issues);
    expect(issue?.title).toBe("edited once");
  });

  it("drops a stale event that arrives after a newer one was already applied", async () => {
    const t1 = new Date("2026-01-01T00:00:01Z");
    const t2 = new Date("2026-01-01T00:00:02Z");

    // t2 (the newer edit) is processed FIRST -- e.g. it hit a faster worker,
    // or t1's delivery was retried by GitHub after a slow response.
    await applyIssueEvent(db, makeEvent({ title: "from t2 (newer)", externalUpdatedAt: t2 }));

    // t1 (the older edit) shows up after. Applying it naively would revert
    // the issue back to stale content -- that's exactly what this guards against.
    const stale = await applyIssueEvent(db, makeEvent({ title: "from t1 (older)", externalUpdatedAt: t1 }));
    expect(stale.outcome).toBe("stale_skipped");

    const [issue] = await db.select().from(schema.issues);
    expect(issue?.title).toBe("from t2 (newer)");
  });

  it("a fresh event on an existing mapping is still applied", async () => {
    const t1 = new Date("2026-01-01T00:00:01Z");
    const t2 = new Date("2026-01-01T00:00:02Z");

    await applyIssueEvent(db, makeEvent({ title: "first", externalUpdatedAt: t1 }));
    const result = await applyIssueEvent(db, makeEvent({ title: "second, newer", externalUpdatedAt: t2 }));

    expect(result.outcome).toBe("applied");
    const [issue] = await db.select().from(schema.issues);
    expect(issue?.title).toBe("second, newer");
  });
});
