import type { PageItem } from "../../src/importer/commit-batch";

export const CONNECTION_ID = "00000000-0000-4000-8000-000000000001";

export function pageItem(sequenceId: number, title: string): PageItem {
  return {
    sequenceId,
    title,
    body: `body of ${title}`,
    externalId: `gh-issue-${sequenceId}`,
    externalUrl: `https://github.com/acme/repo/issues/${sequenceId}`,
    externalUpdatedAt: new Date("2026-01-01T00:00:00Z"),
  };
}
