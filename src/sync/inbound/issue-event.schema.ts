import { z } from "zod";

/**
 * An inbound GitHub issue event as it travels through the queue. This schema is
 * the single definition: the IssueEvent type is derived from it, so a field
 * can't exist in one and be silently stripped by the other.
 */
export const issueEventSchema = z.object({
  idempotencyKey: z.string().min(1), // e.g. "github:<X-GitHub-Delivery>"
  connectionId: z.string().uuid(),
  externalId: z.string().min(1), // GitHub's node_id for the issue
  projectId: z.string().uuid(),
  sequenceId: z.number().int(),
  title: z.string(),
  body: z.string().nullable(),
  // GitHub's issue.updated_at: when the edit happened, not when we received it. An ISO string on the wire.
  externalUpdatedAt: z
    .string()
    .datetime()
    .transform((s) => new Date(s)),
  // GitHub's issue.html_url; display-only, absent => keep whatever we already stored.
  externalUrl: z.string().url().nullable().optional(),
});

export type IssueEvent = z.infer<typeof issueEventSchema>;
