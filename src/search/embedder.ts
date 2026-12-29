import { z } from "zod";
import { EMBEDDING_DIMENSIONS } from "../infra/db/schema";
import { geminiPost, type GeminiTransport } from "./gemini-request";

export interface Embedder {
  model: string;
  /** "document" for stored text, "query" for what someone is searching for. */
  embed(texts: string[], inputType: "document" | "query"): Promise<number[][]>;
}

const responseSchema = z.object({
  embeddings: z.array(z.object({ values: z.array(z.number()).length(EMBEDDING_DIMENSIONS) })),
});

const BATCH_SIZE = 50;

export function geminiEmbedder({ model = "gemini-embedding-2", ...transport }: GeminiTransport & { model?: string }): Embedder {
  async function embedBatch(texts: string[]): Promise<number[][]> {
    const json = await geminiPost(transport, model, "batchEmbedContents", {
      // One request per text: several parts in ONE content would be merged into one vector.
      requests: texts.map((text) => ({
        model: `models/${model}`,
        content: { parts: [{ text }] },
        embedContentConfig: { outputDimensionality: EMBEDDING_DIMENSIONS },
      })),
    });
    const { embeddings } = responseSchema.parse(json);
    if (embeddings.length !== texts.length) throw new Error(`expected ${texts.length} embeddings, got ${embeddings.length}`);
    return embeddings.map((e) => e.values);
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
