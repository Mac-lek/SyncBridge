/** Searches issues by meaning:  npm run search -- "your question" */
import { loadEnv } from "../config/env";
import { createDatabase } from "../infra/db/client";
import { searchIssues } from "../search/search-issues";
import { geminiFromEnv } from "./gemini-from-env";

async function main() {
  const query = process.argv.slice(2).join(" ").trim();
  if (!query) throw new Error('Usage: npm run search -- "your question"');

  const env = loadEnv();
  const embedder = geminiFromEnv();
  const { db, pool } = createDatabase(env);
  try {
    for (const hit of await searchIssues(db, embedder, query)) {
      console.log(`${hit.similarity.toFixed(2)}  ${hit.project}#${hit.sequenceId}  ${hit.title}`);
    }
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exitCode = 1;
});
