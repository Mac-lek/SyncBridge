import { geminiEmbedder, type Embedder } from "../search/embedder";

export function geminiFromEnv(): Embedder {
  const apiKey = process.env.GEMINI_API_KEY;
  if (!apiKey) throw new Error("Set GEMINI_API_KEY in .env");
  return geminiEmbedder({ apiKey });
}
