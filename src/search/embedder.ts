import { z } from "zod";
import { EMBEDDING_DIMENSIONS } from "../infra/db/schema";

export interface Embedder {
  model: string;
  /** "document" for stored text, "query" for what someone is searching for. */
  embed(texts: string[], inputType: "document" | "query"): Promise<number[][]>;
}

const responseSchema = z.object({
  embeddings: z.array(z.object({ values: z.array(z.number()).length(EMBEDDING_DIMENSIONS) })),
});

export interface GeminiOptions {
  apiKey: string;
  model?: string;
  /** Replaced in tests. */
  fetch?: typeof fetch;
  sleep?: (ms: number) => Promise<void>;
}

const BATCH_SIZE = 50;
const MAX_RATE_LIMIT_RETRIES = 6;

export function geminiEmbedder({
  apiKey,
  model = "gemini-embedding-2",
  fetch: send = fetch,
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
}: GeminiOptions): Embedder {
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${model}:batchEmbedContents`;

  async function embedBatch(texts: string[]): Promise<number[][]> {
    for (let attempt = 0; ; attempt++) {
      const response = await send(url, {
        method: "POST",
        headers: { "content-type": "application/json", "x-goog-api-key": apiKey },
        // One request per text: several parts in ONE content would be merged into one vector.
        body: JSON.stringify({
          requests: texts.map((text) => ({
            model: `models/${model}`,
            content: { parts: [{ text }] },
            embedContentConfig: { outputDimensionality: EMBEDDING_DIMENSIONS },
          })),
        }),
        signal: AbortSignal.timeout(60_000),
      });
      // The free tier has low limits, so wait rather than fail.
      if (response.status === 429 && attempt < MAX_RATE_LIMIT_RETRIES) {
        await sleep(Number(response.headers.get("retry-after")) * 1000 || 30_000);
        continue;
      }
      if (!response.ok) throw new Error(`embedding request failed with ${response.status}: ${await response.text()}`);

      const { embeddings } = responseSchema.parse(await response.json());
      if (embeddings.length !== texts.length) throw new Error(`expected ${texts.length} embeddings, got ${embeddings.length}`);
      return embeddings.map((e) => e.values);
    }
  }

  return {
    model,
    async embed(texts, inputType) {
      // This model takes no task-type field; the task is stated in the text itself.
      const prefix = inputType === "query" ? "task: search result | query: " : "title: none | text: ";
      const vectors: number[][] = [];
      for (let i = 0; i < texts.length; i += BATCH_SIZE) {
        vectors.push(...(await embedBatch(texts.slice(i, i + BATCH_SIZE).map((t) => prefix + t))));
      }
      return vectors;
    },
  };
}
