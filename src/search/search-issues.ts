import { sql } from "drizzle-orm";
import type { Database } from "../infra/db/client";
import type { Embedder } from "./embedder";

export type SearchHit = { sequenceId: number; title: string; project: string; similarity: number };

/**
 * The issues closest in meaning to `query`. An issue with several chunks is
 * ranked by its best one.
 *
 * This compares against every vector, which is exact and fast enough for
 * thousands of issues. Using the HNSW index needs an ORDER BY on the distance
 * itself, with grouping done afterwards -- a change for when size demands it.
 */
export async function searchIssues(db: Database, embedder: Embedder, query: string, limit = 5): Promise<SearchHit[]> {
  const [vector] = await embedder.embed([query], "query");
  const literal = JSON.stringify(vector);
  const { rows } = await db.execute<{ sequence_id: number; title: string; project: string; similarity: number }>(sql`
    SELECT i.sequence_id, i.title, p.identifier AS project,
           1 - min(e.embedding <=> ${literal}::vector) AS similarity
    FROM issue_embeddings e
    JOIN issues i ON i.id = e.issue_id
    JOIN projects p ON p.id = i.project_id
    WHERE e.model = ${embedder.model}
    GROUP BY i.id, p.identifier
    ORDER BY similarity DESC
    LIMIT ${limit}
  `);
  return rows.map((r) => ({
    sequenceId: r.sequence_id,
    title: r.title,
    project: r.project,
    similarity: Number(r.similarity),
  }));
}
