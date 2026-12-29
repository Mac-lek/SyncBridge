/** Answers a question from the imported issues:  npm run ask -- "your question" */
import { loadEnv } from "../config/env";
import { createDatabase } from "../infra/db/client";
import { answerQuestion } from "../search/answer";
import { geminiGenerator } from "../search/generator";
import { geminiFromEnv } from "./gemini-from-env";

async function main() {
  const question = process.argv.slice(2).join(" ").trim();
  if (!question) throw new Error('Usage: npm run ask -- "your question"');

  const env = loadEnv();
  const embedder = geminiFromEnv();
  const model = process.env.GEMINI_ANSWER_MODEL;
  const generator = geminiGenerator({ apiKey: process.env.GEMINI_API_KEY!, ...(model ? { model } : {}) });
  const { db, pool } = createDatabase(env);
  try {
    const { claims, sources } = await answerQuestion(db, embedder, generator, question);
    if (claims.length === 0) {
      console.log("The imported issues don't answer that.");
      return;
    }
    for (const claim of claims) console.log(`${claim.text} ${claim.sources.map((n) => `[${n}]`).join("")}`);
    console.log("\nSources");
    for (const s of sources) console.log(`[${s.n}] ${s.project}#${s.sequenceId}  ${s.title}\n    ${s.url ?? "(no link)"}`);
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exitCode = 1;
});
