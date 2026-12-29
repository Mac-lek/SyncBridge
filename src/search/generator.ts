import { z } from "zod";
import { geminiPost, type GeminiTransport } from "./gemini-request";

/** A language model that replies with JSON matching `schema`. */
export interface Generator {
  generate(system: string, prompt: string, schema: object): Promise<unknown>;
}

const responseSchema = z.object({
  candidates: z
    .array(
      z.object({
        finishReason: z.string().optional(),
        content: z
          .object({ parts: z.array(z.object({ text: z.string().optional(), thought: z.boolean().optional() })).optional() })
          .optional(),
      }),
    )
    .optional(),
});

export function geminiGenerator({ model = "gemini-3.8-flash", ...transport }: GeminiTransport & { model?: string }): Generator {
  return {
    async generate(system, prompt, schema) {
      const json = await geminiPost(transport, model, "generateContent", {
        systemInstruction: { parts: [{ text: system }] },
        contents: [{ role: "user", parts: [{ text: prompt }] }],
        generationConfig: { responseMimeType: "application/json", responseJsonSchema: schema },
      });
      const candidate = responseSchema.parse(json).candidates?.[0];
      // Anything but STOP means blocked or cut off: not an answer to build on.
      if (candidate?.finishReason !== "STOP") {
        throw new Error(`the model did not finish its answer (${candidate?.finishReason ?? "no candidate"})`);
      }
      const text = (candidate.content?.parts ?? [])
        .filter((p) => !p.thought)
        .map((p) => p.text ?? "")
        .join("");
      return JSON.parse(text);
    },
  };
}
