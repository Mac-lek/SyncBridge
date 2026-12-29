export interface GeminiTransport {
  apiKey: string;
  /** Replaced in tests. */
  fetch?: typeof fetch;
  sleep?: (ms: number) => Promise<void>;
}

const MAX_RETRIES = 6;

/**
 * POSTs to a Gemini model and returns the parsed JSON, waiting out the failures
 * that pass on their own. Neither embedding nor generating changes anything
 * remotely, so asking again is safe.
 */
export async function geminiPost(
  {
    apiKey,
    fetch: send = fetch,
    sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  }: GeminiTransport,
  model: string,
  method: "batchEmbedContents" | "generateContent",
  body: unknown,
): Promise<unknown> {
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${model}:${method}`;

  for (let attempt = 0; ; attempt++) {
    const backoffMs = 2_000 * 2 ** attempt;
    let response: Response;
    try {
      response = await send(url, {
        method: "POST",
        headers: { "content-type": "application/json", "x-goog-api-key": apiKey },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(60_000),
      });
    } catch (err) {
      // A timeout or dropped connection.
      if (attempt >= MAX_RETRIES) throw err;
      await sleep(backoffMs);
      continue;
    }
    if (response.ok) return response.json();

    const detail = await response.text();
    // A used-up daily quota won't come back in a few seconds.
    const passing = response.status >= 500 || (response.status === 429 && !detail.includes("PerDay"));
    if (!passing || attempt >= MAX_RETRIES) throw new Error(`Gemini request failed with ${response.status}: ${detail}`);
    await sleep(response.status === 429 ? Number(response.headers.get("retry-after")) * 1000 || 30_000 : backoffMs);
  }
}
