import { eq, sql } from "drizzle-orm";
import type { Database } from "../infra/db/client";
import { withTransaction } from "../infra/db/client";
import { issueEmbeddings } from "../infra/db/schema";
import { chunkIssue } from "./chunk";
import type { Embedder } from "./embedder";

type StaleIssue = { id: string; title: string; body: string | null; source_hash: string };

/**
 * Embeds up to `limit` issues whose vectors are missing or out of date, and
 * returns how many it handled. Call it until it returns 0.
 *
 * Nothing has to tell it what changed: it compares a hash of each issue's
 * current text with the hash stored beside its vectors. A missed event, a
 * duplicate or a crash halfway all end the same way -- the next pass finds
 * whatever is still stale.
 *
 * If an issue is edited while we're waiting for the model, we store the hash
 * of the OLD text (the text we actually embedded), so it shows up as stale
 * again on the next pass.
 */
export async function embedStaleIssues(db: Database, embedder: Embedder, limit = 20): Promise<number> {
  const { rows } = await db.execute<StaleIssue>(sql`
    SELECT i.id, i.title, i.body, md5(i.title || E'\n' || coalesce(i.body, '')) AS source_hash
    FROM issues i
    LEFT JOIN issue_embeddings e ON e.issue_id = i.id AND e.chunk_index = 0
    WHERE e.issue_id IS NULL
       OR e.source_hash <> md5(i.title || E'\n' || coalesce(i.body, ''))
       OR e.model <> ${embedder.model}
    ORDER BY i.id
    LIMIT ${limit}
  `);

  for (const issue of rows) {
    const chunks = chunkIssue(issue.title, issue.body);
    // Outside the transaction: never hold locks while waiting on the network.
    const vectors = await embedder.embed(chunks, "document");

    await withTransaction(db, async (tx) => {
      // Two workers can pick the same issue. The row lock makes their
      // delete-and-insert take turns instead of colliding.
      await tx.execute(sql`SELECT 1 FROM issues WHERE id = ${issue.id} FOR UPDATE`);
      await tx.delete(issueEmbeddings).where(eq(issueEmbeddings.issueId, issue.id));
      await tx.insert(issueEmbeddings).values(
        chunks.map((content, chunkIndex) => ({
          issueId: issue.id,
          chunkIndex,
          content,
          embedding: vectors[chunkIndex]!,
          sourceHash: issue.source_hash,
          model: embedder.model,
        })),
      );
    });
  }
  return rows.length;
}
