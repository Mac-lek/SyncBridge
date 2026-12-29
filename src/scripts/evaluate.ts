/** Measures search quality against questions with known answers:  npm run eval */
import { readFileSync } from "node:fs";
import { z } from "zod";
import { loadEnv } from "../config/env";
import { createDatabase } from "../infra/db/client";
import { rankOf, score } from "../search/score";
import { searchIssues } from "../search/search-issues";
import { geminiFromEnv } from "./gemini-from-env";

const fileSchema = z.object({
  project: z.string(),
  // Any one of the expected issue numbers counts as a correct answer.
  questions: z.array(z.object({ question: z.string(), expected: z.array(z.number().int()).min(1) })).min(1),
});

async function main() {
  const { project, questions } = fileSchema.parse(JSON.parse(readFileSync("eval/questions.json", "utf8")));
  const env = loadEnv();
  const embedder = geminiFromEnv();
  const { db, pool } = createDatabase(env);
  try {
    const ranks: (number | null)[] = [];
    for (const { question, expected } of questions) {
      const hits = (await searchIssues(db, embedder, question, 10)).filter((h) => h.project === project);
      const results = hits.map((h) => h.sequenceId);
      const rank = rankOf(results, expected);
      ranks.push(rank);
      const miss = rank === 1 ? "" : `   wanted ${expected.join("/")}, got ${results.slice(0, 3).join(", ")}`;
      console.log(`${rank === null ? " -" : String(rank).padStart(2)}  ${question}${miss}`);
    }
    const { hitAt1, hitAt5, mrr } = score(ranks);
    const percent = (n: number) => `${Math.round(n * 100)}%`;
    console.log(`\n${ranks.length} questions | first place ${percent(hitAt1)} | top 5 ${percent(hitAt5)} | MRR ${mrr.toFixed(2)}`);
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exitCode = 1;
});
