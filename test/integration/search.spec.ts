import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { eq } from "drizzle-orm";
import { drizzle } from "drizzle-orm/node-postgres";
import { migrate } from "drizzle-orm/node-postgres/migrator";
import { Pool } from "pg";
import { answerQuestion } from "../../src/search/answer";
import * as schema from "../../src/infra/db/schema";
import { embedStaleIssues } from "../../src/search/embed-issues";
import type { Embedder } from "../../src/search/embedder";
import { searchIssues } from "../../src/search/search-issues";

/**
 * Runs against real pgvector with a stand-in embedder: each dimension counts
 * one keyword. It tests the plumbing, not how good a real model's search is.
 */
const WORDS = ["login", "timeout", "colour"];
const fake: Embedder = {
  model: "fake-1",
  async embed(texts) {
    return texts.map((t) => {
      const v = new Array<number>(schema.EMBEDDING_DIMENSIONS).fill(0);
      WORDS.forEach((w, i) => (v[i] = t.toLowerCase().split(w).length - 1));
      v[WORDS.length] = 0.01; // cosine distance is undefined for an all-zero vector
      return v;
    });
  },
};

describe("issue embeddings and search", () => {
  let container: StartedPostgreSqlContainer;
  let pool: Pool;
  let db: ReturnType<typeof drizzle<typeof schema>>;
  let projectId: string;

  beforeAll(async () => {
    container = await new PostgreSqlContainer("pgvector/pgvector:pg16").start();
    pool = new Pool({ connectionString: container.getConnectionUri() });
    db = drizzle(pool, { schema });
    await migrate(db, { migrationsFolder: "./src/infra/db/migrations" });
  }, 120_000);

  afterAll(async () => {
    await pool.end();
    await container.stop();
  });

  beforeEach(async () => {
    await pool.query("TRUNCATE TABLE issues, projects RESTART IDENTITY CASCADE");
    const [project] = await db.insert(schema.projects).values({ identifier: "acme/repo", name: "acme" }).returning();
    projectId = project!.id;
    await db.insert(schema.issues).values([
      { projectId, sequenceId: 1, title: "login fails", body: "cannot login" },
      { projectId, sequenceId: 2, title: "request timeout", body: null },
    ]);
  });

  it("embeds each issue once", async () => {
    expect(await embedStaleIssues(db, fake)).toBe(2);
    expect(await embedStaleIssues(db, fake)).toBe(0);
  });

  it("ranks the closest issue first", async () => {
    await embedStaleIssues(db, fake);
    const hits = await searchIssues(db, fake, "why does login break?");
    expect(hits.map((h) => h.sequenceId)).toEqual([1, 2]);
  });

  it("can be limited to one project", async () => {
    await embedStaleIssues(db, fake);
    expect(await searchIssues(db, fake, "login", { project: "other/repo" })).toEqual([]);
    expect(await searchIssues(db, fake, "login", { project: "acme/repo", limit: 1 })).toHaveLength(1);
  });

  it("keeps only claims that cite a retrieved issue", async () => {
    await embedStaleIssues(db, fake);
    const generator = {
      generate: async () => ({
        claims: [
          { text: "Login is broken.", sources: [1, 99] },
          { text: "Made up.", sources: [99] },
          { text: "Uncited.", sources: [] },
        ],
      }),
    };
    const answer = await answerQuestion(db, fake, generator, "login");

    expect(answer.claims).toEqual([{ text: "Login is broken.", sources: [1] }]);
    expect(answer.sources).toMatchObject([{ n: 1, sequenceId: 1, body: "cannot login" }]);
  });

  it("re-embeds an issue after it is edited", async () => {
    await embedStaleIssues(db, fake);
    await db.update(schema.issues).set({ title: "wrong colour", body: null }).where(eq(schema.issues.sequenceId, 1));

    expect(await embedStaleIssues(db, fake)).toBe(1);
    expect((await searchIssues(db, fake, "colour"))[0]).toMatchObject({ sequenceId: 1, title: "wrong colour" });
  });

  it("catches an edit made while the model was being called", async () => {
    const editsMidway: Embedder = {
      ...fake,
      async embed(texts, type) {
        await db.update(schema.issues).set({ body: "edited" }).where(eq(schema.issues.sequenceId, 2));
        return fake.embed(texts, type);
      },
    };
    await embedStaleIssues(db, editsMidway);
    expect(await embedStaleIssues(db, fake)).toBeGreaterThan(0);
  });
});
