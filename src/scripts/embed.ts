/** Embeds every issue that needs it:  npm run embed */
import { loadEnv } from "../config/env";
import { createDatabase } from "../infra/db/client";
import { embedStaleIssues } from "../search/embed-issues";
import { geminiFromEnv } from "./gemini-from-env";

async function main() {
  const env = loadEnv();
  const embedder = geminiFromEnv();
  const { db, pool } = createDatabase(env);
  try {
    let total = 0;
    for (let n = await embedStaleIssues(db, embedder); n > 0; n = await embedStaleIssues(db, embedder)) {
      total += n;
      console.log(`embedded ${total} issues`);
    }
    console.log(total === 0 ? "Everything is already up to date." : "Done.");
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exitCode = 1;
});
