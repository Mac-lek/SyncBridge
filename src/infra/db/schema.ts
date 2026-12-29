import {
  pgTable,
  text,
  uuid,
  integer,
  bigint,
  timestamp,
  jsonb,
  unique,
  pgEnum,
  pgSequence,
  vector,
  index,
  primaryKey,
} from "drizzle-orm/pg-core";

// --- Domain: the tiny internal tracker we're syncing GitHub into ---

export const projects = pgTable("projects", {
  id: uuid("id").defaultRandom().primaryKey(),
  identifier: text("identifier").notNull().unique(), // e.g. "SYNC"
  name: text("name").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
});

export const issues = pgTable(
  "issues",
  {
    id: uuid("id").defaultRandom().primaryKey(),
    projectId: uuid("project_id").notNull().references(() => projects.id),
    sequenceId: integer("sequence_id").notNull(), // per-project human-readable number, e.g. SYNC-42
    title: text("title").notNull(),
    body: text("body"),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [unique().on(table.projectId, table.sequenceId)],
);

/**
 * external_mappings is the join between "a thing on GitHub" and "a thing in our DB".
 *
 * Both UNIQUE constraints together are what stop duplicate imports/syncs, no matter
 * how many times a webhook or import batch is replayed:
 *   - (connectionId, entityType, externalId) -> at most one internal row per GitHub entity
 *   - (connectionId, entityType, internalId) -> at most one GitHub entity per internal row
 */
export const externalMappings = pgTable(
  "external_mappings",
  {
    id: uuid("id").defaultRandom().primaryKey(),
    connectionId: uuid("connection_id").notNull(), // FK added once `connections` exists
    entityType: text("entity_type").notNull(), // 'issue' | 'comment' | ...
    externalId: text("external_id").notNull(), // GitHub's node_id or numeric id, as a string
    internalId: uuid("internal_id").notNull(),
    /**
     * Where this entity lives on GitHub (the issue's html_url). Nullable on
     * purpose: it's display-only metadata, not part of the identity -- the
     * unique constraints above are, and they never look at this column. Rows
     * written before it existed stay valid instead of needing a backfill.
     */
    externalUrl: text("external_url"),
    /**
     * The timestamp GitHub attached to the last event we actually applied --
     * not the time we received it. This is the monotonic guard: an inbound
     * event only gets applied if its own updated_at is newer than this value
     * (see applyIssueEvent). Delivery order is not trustworthy; this column
     * is, because GitHub assigns it when the edit actually happens.
     */
    externalUpdatedAt: timestamp("external_updated_at", { withTimezone: true }).notNull(),
  },
  (table) => [
    unique("uq_mapping_external").on(table.connectionId, table.entityType, table.externalId),
    unique("uq_mapping_internal").on(table.connectionId, table.entityType, table.internalId),
  ],
);

/**
 * processed_events is the idempotency ledger. The primary key IS the guarantee:
 * inserting the same key twice fails the second insert (or, with
 * ON CONFLICT DO NOTHING, inserts zero rows) at the database level, even if two
 * workers race to process the same event at the exact same instant.
 *
 * Crucially, the row is inserted in the SAME transaction as the domain write it
 * guards. That's what makes "duplicate detected" and "data written" atomic:
 * either both happen or neither does. See applyIssueEvent in
 * src/sync/inbound/apply-issue-event.ts for the full mechanism.
 */
export const processedEvents = pgTable("processed_events", {
  idempotencyKey: text("idempotency_key").primaryKey(), // e.g. "github:<delivery-id>"
  processedAt: timestamp("processed_at", { withTimezone: true }).notNull().defaultNow(),
  result: jsonb("result"), // small debugging breadcrumb: what entity this event touched
  /**
   * How many times this event was delivered AGAIN after the first successful
   * apply. Lives on the ledger row (not in a Redis counter) so it commits in
   * the same transaction as the duplicate detection: a crash can't leave the
   * event deduplicated but uncounted, and the count survives a Redis flush.
   */
  duplicateCount: integer("duplicate_count").notNull().default(0),
});

// --- Topic 3: crash recovery for the historical importer ---

export const importBatchStatus = pgEnum("import_batch_status", ["pending", "in_progress", "completed", "failed"]);

/**
 * A global, strictly-increasing counter used as the fencing token (see below).
 * It's deliberately NOT per-row: every lease grant across every batch draws
 * from the same sequence, so any two tokens are comparable and a fresh one
 * is always greater than every token issued before it.
 */
export const importFencingTokenSeq = pgSequence("import_fencing_token_seq", { startWith: 1 });

export const importJobStatus = pgEnum("import_job_status", ["running", "completed", "failed"]);

/**
 * Why a batch is sitting in 'pending' with a future not_before. Without this,
 * "backing off after an error" and "GitHub told the fleet to slow down" are
 * indistinguishable rows -- and they mean different things to an operator
 * (one needs a look, the other just needs patience).
 */
export const importBatchRetryReason = pgEnum("import_batch_retry_reason", ["error", "rate_limited"]);

/**
 * One row per "import this project's GitHub history" request. A job owns a
 * chain of import_batches. Completion is recorded by commitBatch in the SAME
 * transaction that commits the final page, so "completed" can never be true
 * while the last page's issues are missing (or the reverse).
 */
export const importJobs = pgTable("import_jobs", {
  id: uuid("id").defaultRandom().primaryKey(),
  projectId: uuid("project_id").notNull().references(() => projects.id),
  /**
   * Which GitHub connection this job imports from; it becomes the
   * connection_id on every external_mappings row the job writes. Nullable only
   * because jobs created before this column existed have none -- commitBatch
   * skips mappings for those instead of inventing an id. startImportJob
   * requires it for every new job.
   */
  connectionId: uuid("connection_id"),
  status: importJobStatus("status").notNull().default("running"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
});

/**
 * One row per page of a GitHub import. Pages within a job form a chain --
 * page N's cursor is only known after page N-1 was fetched -- so seq is
 * strictly ordered and unique per job.
 *
 * The lease/fencing columns exist to answer one question honestly: "is the
 * worker that's about to commit this batch still the one who's allowed to?"
 * See leaseBatch/commitBatch in src/importer for how they're used together.
 */
export const importBatches = pgTable(
  "import_batches",
  {
    id: uuid("id").defaultRandom().primaryKey(),
    jobId: uuid("job_id").notNull().references(() => importJobs.id),
    seq: integer("seq").notNull(),
    cursorIn: text("cursor_in"), // null => this is the first page
    status: importBatchStatus("status").notNull().default("pending"),
    lockedBy: text("locked_by"),
    leaseExpiresAt: timestamp("lease_expires_at", { withTimezone: true }),
    /**
     * Stamped with a fresh value from importFencingTokenSeq every time a
     * batch is leased -- including a re-lease after the reaper frees an
     * expired one. A worker's commit is only honored if this still matches
     * the token it was leased with; otherwise it's a zombie and its commit
     * is rejected, whether or not it actually crashed.
     */
    fencingToken: bigint("fencing_token", { mode: "number" }),
    itemCount: integer("item_count"),
    /**
     * Incremented every time the batch is leased -- whether the attempt then
     * fails, crashes, or just gets slow. Counting claims (not errors) means a
     * "poison" page that kills its worker outright still runs out of
     * attempts, even though no code ever got to record an error.
     */
    attempts: integer("attempts").notNull().default(0),
    /**
     * Backoff: leaseBatch ignores the batch until this time. Stored on the row
     * (not in the worker's memory) because the next attempt is usually made by
     * a DIFFERENT worker that knows nothing about the failure.
     */
    notBefore: timestamp("not_before", { withTimezone: true }),
    /**
     * Only meaningful while not_before is set: why the last attempt was
     * released. Cleared on every lease, so a stale reason can never describe
     * a batch that is currently running.
     */
    retryReason: importBatchRetryReason("retry_reason"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [unique("uq_batch_job_seq").on(table.jobId, table.seq)],
);

// --- Search: vector embeddings of issues ---

/** Must match the embedding model's output size. */
export const EMBEDDING_DIMENSIONS = 1536;

/**
 * Derived data: every row can be rebuilt from `issues`. A long issue is split
 * into several chunks, each with its own vector.
 */
export const issueEmbeddings = pgTable(
  "issue_embeddings",
  {
    issueId: uuid("issue_id")
      .notNull()
      .references(() => issues.id, { onDelete: "cascade" }),
    chunkIndex: integer("chunk_index").notNull(),
    content: text("content").notNull(),
    embedding: vector("embedding", { dimensions: EMBEDDING_DIMENSIONS }).notNull(),
    /**
     * Hash of the title and body these vectors were made from. When it no
     * longer matches the issue, the vectors are stale (see embed-issues.ts).
     */
    sourceHash: text("source_hash").notNull(),
    model: text("model").notNull(), // vectors from different models can't be compared
    embeddedAt: timestamp("embedded_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [
    primaryKey({ columns: [table.issueId, table.chunkIndex] }),
    index("issue_embeddings_hnsw").using("hnsw", table.embedding.op("vector_cosine_ops")),
  ],
);
