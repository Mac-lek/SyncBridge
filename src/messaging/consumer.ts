import type { ConfirmChannel, ConsumeMessage } from "amqplib";
import { z } from "zod";
import type { IssueEvent } from "../sync/inbound/apply-issue-event";
import { topologyNames } from "./topology";

const issueEventSchema = z.object({
  idempotencyKey: z.string().min(1),
  connectionId: z.string().uuid(),
  externalId: z.string().min(1),
  projectId: z.string().uuid(),
  sequenceId: z.number().int(),
  title: z.string(),
  body: z.string().nullable(),
  externalUpdatedAt: z.string().datetime().transform((s) => new Date(s)),
});

export interface ConsumerOptions {
  prefix: string;
  handler: (event: IssueEvent) => Promise<void>;
  /** Max unacked messages in flight to this consumer. */
  prefetch?: number;
  /** Retries after the first attempt before a message is parked in the dead queue. */
  maxRetries?: number;
}

/**
 * Starts consuming the work queue. The contract with the broker:
 *
 *   deliver -> we process -> ACK    : message removed. Done.
 *   deliver -> we crash   (no ack)  : broker redelivers it. At-least-once.
 *   deliver -> we nack(requeue=false): broker dead-letters it (the retry loop).
 *
 * Because "we crash after doing the work but before acking" is a normal
 * thing that happens, the SAME message can be handled more than once. That
 * is not a bug in the broker; it's the price of not losing messages. The
 * handler must therefore be idempotent -- which is exactly what
 * applyIssueEvent's idempotency key (Topic 1) is for. The two halves only
 * work together: at-least-once delivery + idempotent handling = effectively
 * once.
 *
 * Ack AFTER the work is durable (after applyIssueEvent's Postgres commit),
 * never before. Acking first turns a crash into a silently lost event.
 */
export async function startConsumer(
  ch: ConfirmChannel,
  { prefix, handler, prefetch = 10, maxRetries = 3 }: ConsumerOptions,
): Promise<{ stop(): Promise<void> }> {
  const names = topologyNames(prefix);

  // PREFETCH: without a limit the broker pushes the whole queue at us at
  // once. Every one of those is "unacked", so a crash requeues all of them,
  // and one slow message blocks the rest of that batch while other consumers
  // sit idle. A small prefetch keeps work spread across consumers.
  await ch.prefetch(prefetch);

  const { consumerTag } = await ch.consume(
    names.inboundQueue,
    (msg) => {
      if (msg) void process(msg);
    },
    { noAck: false },
  );

  async function process(msg: ConsumeMessage): Promise<void> {
    try {
      let event: IssueEvent;
      try {
        event = issueEventSchema.parse(JSON.parse(msg.content.toString("utf8")));
      } catch (err) {
        // Malformed payload: retrying can't fix it -- the next attempt reads
        // the same bytes. Straight to the dead queue; skip the retry loop.
        await park(msg, `malformed: ${err instanceof Error ? err.message : String(err)}`);
        ch.ack(msg);
        return;
      }

      try {
        await handler(event);
        ch.ack(msg);
      } catch (err) {
        if (retryCount(msg, names.inboundQueue) >= maxRetries) {
          await park(msg, `gave up after ${maxRetries} retries: ${err instanceof Error ? err.message : String(err)}`);
          ch.ack(msg);
        } else {
          ch.nack(msg, false, false); // allUpTo=false, requeue=false -> dead-letter to the retry queue
        }
      }
    } catch {
      // Couldn't even ack/nack/park (channel closed). Do nothing: an unacked
      // message is redelivered by the broker, which is the safe outcome.
    }
  }

  /**
   * Moves a message to the dead queue and waits for the broker's confirm
   * BEFORE the caller acks the original. Crash in between => the original is
   * redelivered and parked again (a duplicate in the dead queue is harmless;
   * losing the message is not).
   */
  function park(msg: ConsumeMessage, reason: string): Promise<void> {
    return new Promise((resolve, reject) => {
      ch.sendToQueue(
        names.deadQueue,
        msg.content,
        {
          persistent: true,
          messageId: msg.properties.messageId,
          headers: { "x-failure-reason": reason },
        },
        (err) => (err ? reject(err) : resolve()),
      );
    });
  }

  return {
    async stop() {
      await ch.cancel(consumerTag);
    },
  };
}

/**
 * How many times this message has already been rejected from `queue`.
 * RabbitMQ records every dead-lettering in an `x-death` header, one entry per
 * (queue, reason) with a running `count` -- so the retry count lives IN the
 * message, and survives consumer restarts and moving between consumers. No
 * external counter to keep in sync.
 */
function retryCount(msg: ConsumeMessage, queue: string): number {
  const deaths = (msg.properties.headers?.["x-death"] ?? []) as Array<{ queue: string; reason: string; count: number }>;
  return Number(deaths.find((d) => d.queue === queue && d.reason === "rejected")?.count ?? 0);
}
