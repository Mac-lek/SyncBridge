const MAX_CHUNK_CHARS = 2_000;

/**
 * Splits an issue into pieces small enough that each vector describes one
 * thing. Breaks between paragraphs where it can. Every chunk starts with the
 * title, so a piece from the middle of a long issue still says what it's about.
 */
export function chunkIssue(title: string, body: string | null, maxChars = MAX_CHUNK_CHARS): string[] {
  const pieces = (body ?? "")
    .split(/\n\s*\n/)
    .map((p) => p.trim())
    .filter(Boolean)
    // A single huge paragraph (a stack trace, a log dump) is cut by length.
    .flatMap((p) => p.match(new RegExp(`[\\s\\S]{1,${maxChars}}`, "g")) ?? []);

  const groups: string[] = [];
  for (const piece of pieces) {
    const last = groups[groups.length - 1];
    if (last !== undefined && last.length + piece.length + 2 <= maxChars) groups[groups.length - 1] = `${last}\n\n${piece}`;
    else groups.push(piece);
  }
  return groups.length === 0 ? [title] : groups.map((g) => `${title}\n\n${g}`);
}
