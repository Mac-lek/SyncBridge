import { randomUUID } from "node:crypto";
import amqp, { type ChannelModel, type ConfirmChannel } from "amqplib";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { eq } from "drizzle-orm";
import { migrate } from "drizzle-orm/node-postgres/migrator";
import { drizzle } from "drizzle-orm/node-postgres";
import { Pool } from "pg";
import { loadEnv } from "../../src/config/env";
import { startConsumer } from "../../src/messaging/consumer";
import { EventPublisher, UnroutableMessageError } from "../../src/messaging/publisher";
import { declareTopology, deleteTopology, type TopologyNames } from "../../src/messaging/topology";
import * as schema from "../../src/infra/db/schema";
import { applyIssueEvent, type IssueEvent } from "../../src/sync/inbound/apply-issue-event";

/**
 * Topic 5: RabbitMQ. Runs against the broker from docker-compose
 * (RABBITMQ_URL) and a throwaway Postgres container. Every test gets its own
 * randomly-prefixed exchanges/queues and deletes them afterwards, so tests
 * can't see each other's messages -- or anything real you have in the broker.
 */
describe("RabbitMQ messaging", () => {
  let connection: ChannelModel;
  let container: StartedPostgreSqlContainer;
  let pool: Pool;
  let db: ReturnType<typeof drizzle<typeof schema>>;
  let projectId: string;

  let ch: ConfirmChannel;
  let prefix: string;
  let names: TopologyNames;
  let publisher: EventPublisher;
  const extraChannels: Array<{ close(): Promise<void> }> = [];

  beforeAll(async () => {
    connection = await amqp.connect(loadEnv().RABBITMQ_URL);
    container = await new PostgreSqlContainer("pgvector/pgvector:pg16").start();
    pool = new Pool({ connectionString: container.getConnectionUri() });
    db = drizzle(pool, { schema });
    await migrate(db, { migrationsFolder: "./src/infra/db/migrations" });
  }, 90_000);

  afterAll(async () => {
    await connection.close();
    await pool.end();
    await container.stop();
  });

  beforeEach(async () => {
    await pool.query("TRUNCATE TABLE processed_events, external_mappings, issues, projects RESTART IDENTITY CASCADE");
    const [project] = await db
      .insert(schema.projects)
      .values({ identifier: "SYNC", name: "SyncBridge" })
      .returning({ id: schema.projects.id });
    projectId = project!.id;

    prefix = `t${randomUUID().slice(0, 8)}`;
    ch = await connection.createConfirmChannel();
    names = await declareTopology(ch, { prefix, retryDelayMs: 150 }); // short, so retries don't slow the suite
    publisher = new EventPublisher(ch, prefix);
  });

  afterEach(async () => {
    for (const c of extraChannels.splice(0)) await c.close().catch(() => undefined);
    await deleteTopology(await connection.createChannel(), prefix);
    await ch.close().catch(() => undefined);
  });

  const connectionId = randomUUID();

  function makeEvent(overrides: Partial<IssueEvent> = {}): IssueEvent {
    return {
      idempotencyKey: `github:${randomUUID()}`,
      connectionId,
      externalId: "gh-issue-42",
      projectId,
      sequenceId: 42,
      title: "hello",
      body: null,
      externalUpdatedAt: new Date("2026-01-01T00:00:00Z"),
      ...overrides,
    };
  }

  async function newChannel(): Promise<ConfirmChannel> {
    const c = await connection.createConfirmChannel();
    extraChannels.push(c);
    return c;
  }

  async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 5_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!(await predicate())) {
      if (Date.now() > deadline) throw new Error("waitFor timed out");
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }

  /** Messages READY in the queue (not counting delivered-but-unacked ones). */
  async function depth(queue: string): Promise<number> {
    const probe = await connection.createChannel();
    try {
      return (await probe.checkQueue(queue)).messageCount;
    } finally {
      await probe.close();
    }
  }

  // ---------------------------------------------------------------------
  // The basic path
  // ---------------------------------------------------------------------

  it("routes a published event through the exchange to a consumer, which applies it and acks", async () => {
    const consumerChannel = await newChannel();
    await startConsumer(consumerChannel, {
      prefix,
      handler: async (event) => {
        await applyIssueEvent(db, event);
      },
    });

    await publisher.publishIssueEvent(makeEvent({ title: "from the broker" }));

    await waitFor(async () => (await db.select().from(schema.issues)).length === 1);
    expect((await db.select().from(schema.issues))[0]?.title).toBe("from the broker");

    // Prove it was ACKED, not merely delivered: an unacked message is put
    // back in the queue when its channel closes, so close it and look.
    await consumerChannel.close();
    expect(await depth(names.inboundQueue)).toBe(0);
  });

  it("keeps the GitHub URL on an event that travels through the queue", async () => {
    await startConsumer(await newChannel(), {
      prefix,
      handler: async (event) => {
        await applyIssueEvent(db, event);
      },
    });

    const externalUrl = "https://github.com/acme/repo/issues/42";
    await publisher.publishIssueEvent(makeEvent({ externalUrl }));

    await waitFor(async () => (await db.select().from(schema.externalMappings)).length === 1);
    expect((await db.select().from(schema.externalMappings))[0]?.externalUrl).toBe(externalUrl);
  });

  // ---------------------------------------------------------------------
  // At-least-once delivery, and why the consumer must be idempotent
  // ---------------------------------------------------------------------

  it("redelivers a message whose consumer died before acking, and idempotency absorbs the duplicate", async () => {
    const event = makeEvent();
    await publisher.publishIssueEvent(event);

    // Consumer #1 does the real work -- the Postgres write commits -- and
    // then "crashes" (channel closed) BEFORE it can ack.
    const doomed = await newChannel();
    let firstResult: string | undefined;
    await doomed.consume(names.inboundQueue, async (msg) => {
      if (!msg) return;
      firstResult = (await applyIssueEvent(db, JSON.parse(msg.content.toString(), reviveDates))).outcome;
      await doomed.close(); // never acked
    });
    await waitFor(() => firstResult !== undefined);
    expect(firstResult).toBe("applied");

    // The broker saw no ack, so the message goes back to the queue. A healthy
    // consumer receives it again -- and `redelivered` is set on the delivery.
    const results: string[] = [];
    const healthy = await newChannel();
    await startConsumer(healthy, {
      prefix,
      handler: async (e) => {
        results.push((await applyIssueEvent(db, e)).outcome);
      },
    });
    await waitFor(() => results.length === 1);

    // Handled twice, applied once. At-least-once delivery + an idempotent
    // handler (Topic 1) = effectively once.
    expect(results).toEqual(["duplicate_skipped"]);
    expect(await db.select().from(schema.issues).where(eq(schema.issues.projectId, projectId))).toHaveLength(1);
  });

  // ---------------------------------------------------------------------
  // Failure handling: retry loop and dead queue
  // ---------------------------------------------------------------------

  it("retries a transient failure after the retry-queue delay, then succeeds", async () => {
    let calls = 0;
    await startConsumer(await newChannel(), {
      prefix,
      maxRetries: 3,
      handler: async (event) => {
        calls++;
        if (calls <= 2) throw new Error("database blip");
        await applyIssueEvent(db, event);
      },
    });

    await publisher.publishIssueEvent(makeEvent());

    await waitFor(async () => (await db.select().from(schema.issues)).length === 1);
    expect(calls).toBe(3); // failed, failed, succeeded
    expect(await depth(names.deadQueue)).toBe(0); // recovered: nothing to park
  });

  it("parks a message in the dead queue once retries are exhausted, with the reason attached", async () => {
    let calls = 0;
    await startConsumer(await newChannel(), {
      prefix,
      maxRetries: 2,
      handler: async () => {
        calls++;
        throw new Error("always broken");
      },
    });

    await publisher.publishIssueEvent(makeEvent());

    await waitFor(async () => (await depth(names.deadQueue)) === 1);
    expect(calls).toBe(3); // the first attempt + 2 retries, not forever

    const probe = await connection.createChannel();
    const parked = await probe.get(names.deadQueue, { noAck: true });
    await probe.close();
    expect(String(parked && parked.properties.headers?.["x-failure-reason"])).toMatch(/gave up after 2 retries.*always broken/);
    expect(await depth(names.inboundQueue)).toBe(0);
    expect(await depth(names.retryQueue)).toBe(0);
  });

  it("sends a malformed message straight to the dead queue without retrying", async () => {
    let calls = 0;
    await startConsumer(await newChannel(), {
      prefix,
      handler: async () => {
        calls++;
      },
    });

    // Bypass the publisher's typing and put garbage on the wire.
    ch.publish(names.eventsExchange, "issue.updated", Buffer.from("this is not json"), { persistent: true });

    await waitFor(async () => (await depth(names.deadQueue)) === 1);
    expect(calls).toBe(0); // never reached the handler
  });

  // ---------------------------------------------------------------------
  // Broker fundamentals worth seeing with your own eyes
  // ---------------------------------------------------------------------

  it("limits in-flight messages with prefetch: the next one waits until the first is acked", async () => {
    const raw = await newChannel();
    await raw.prefetch(1);
    const received: string[] = [];
    const pending: Array<() => void> = [];
    await raw.consume(names.inboundQueue, (msg) => {
      if (!msg) return;
      received.push(msg.properties.messageId);
      pending.push(() => raw.ack(msg)); // hold the ack until the test says so
    });

    await publisher.publish("issue.updated", "m1", Buffer.from("{}"));
    await publisher.publish("issue.updated", "m2", Buffer.from("{}"));

    await waitFor(() => received.length === 1);
    await new Promise((resolve) => setTimeout(resolve, 200)); // give m2 a fair chance to (wrongly) arrive
    expect(received).toEqual(["m1"]); // m2 is held back: one unacked message already in flight

    pending[0]!(); // ack m1
    await waitFor(() => received.length === 2);
    expect(received).toEqual(["m1", "m2"]);
  });

  it("fails loudly when a message is unroutable, instead of silently dropping it", async () => {
    // No binding matches "nobody.listens". Without `mandatory` the broker
    // would drop it AND confirm it -- the publisher would think it succeeded.
    await expect(publisher.publish("nobody.listens", "lost-1", Buffer.from("{}"))).rejects.toBeInstanceOf(
      UnroutableMessageError,
    );
    expect(await depth(names.inboundQueue)).toBe(0);
  });
});

/** JSON.parse reviver: the wire format carries dates as ISO strings. */
function reviveDates(key: string, value: unknown): unknown {
  return key === "externalUpdatedAt" && typeof value === "string" ? new Date(value) : value;
}
