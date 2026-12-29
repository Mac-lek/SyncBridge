import type { Channel } from "amqplib";

/**
 * RabbitMQ from first principles -- the pieces, and how they connect.
 *
 *   publisher --> EXCHANGE --(binding: routing-key pattern)--> QUEUE --> consumer
 *
 * - A publisher never writes to a queue. It hands a message to an EXCHANGE
 *   with a routing key. The exchange is a router: it looks at its BINDINGS
 *   and copies the message into every queue whose binding matches. If nothing
 *   matches, the message is silently dropped (see the `mandatory` flag in
 *   publisher.ts). Decoupling "who sends" from "who receives" is the point.
 * - A QUEUE stores messages until a consumer takes one. A delivered message
 *   isn't gone: it is "unacked" until the consumer ACKs it. If the consumer
 *   dies first, the broker puts it back. That is at-least-once delivery.
 *
 * This is the retry loop we declare for the main queue. It is built entirely
 * from dead-lettering -- "when a message dies, re-publish it to another
 * exchange" -- and a message dies when it is rejected (nack, requeue=false),
 * expires (TTL), or overflows a queue.
 *
 *                       nack(requeue=false)
 *   events --> inbound ---------------------> retry exchange --> inbound.retry
 *      ^                                                              |
 *      |              TTL expires (e.g. 5s), dead-letters back        |
 *      +--------------------------------------------------------------+
 *
 *   after maxRetries failures, or a malformed message --> sendToQueue(dead)
 *
 * Why a wait-queue and not "just nack with requeue=true": requeue puts the
 * message straight back at the head of the queue, so a failing message is
 * retried immediately and forever, hammering whatever it depends on -- the
 * same "no breathing room" problem exponential backoff solved for batches.
 * Parking it in a queue nobody consumes, with a TTL, IS the delay: no timers,
 * no scheduler, and it survives a consumer or broker restart.
 *
 * Everything is namespaced by `prefix` so tests (and, later, other
 * environments) get isolated queues instead of fighting over one set.
 */
export interface TopologyNames {
  eventsExchange: string; // publishers send here
  retryExchange: string; // failed messages are dead-lettered here
  inboundQueue: string; // the work queue consumers read
  retryQueue: string; // the waiting room: TTL, then back to the work queue
  deadQueue: string; // the parking lot for messages we gave up on
}

export function topologyNames(prefix: string): TopologyNames {
  return {
    eventsExchange: `${prefix}.events`,
    retryExchange: `${prefix}.retry`,
    inboundQueue: `${prefix}.inbound`,
    retryQueue: `${prefix}.inbound.retry`,
    deadQueue: `${prefix}.dead`,
  };
}

export const ISSUE_ROUTING_PATTERN = "issue.*";

export async function declareTopology(
  ch: Channel,
  { prefix, retryDelayMs = 5_000 }: { prefix: string; retryDelayMs?: number },
): Promise<TopologyNames> {
  const names = topologyNames(prefix);

  // 'topic' exchanges match routing keys against patterns ("issue.*" matches
  // "issue.updated"), so new event kinds can be added without a new exchange.
  // durable: the exchange definition survives a broker restart.
  await ch.assertExchange(names.eventsExchange, "topic", { durable: true });
  // 'fanout' ignores the routing key and copies to every bound queue; right
  // for the retry exchange, which has exactly one queue behind it.
  await ch.assertExchange(names.retryExchange, "fanout", { durable: true });

  await ch.assertQueue(names.inboundQueue, {
    durable: true,
    // The hook that makes the loop work: a nack'd message from this queue is
    // re-published to the retry exchange. Its original routing key is kept,
    // so it can be routed correctly when it comes back.
    deadLetterExchange: names.retryExchange,
  });
  await ch.assertQueue(names.retryQueue, {
    durable: true,
    // Nobody consumes this queue. Messages sit until the TTL expires, then
    // dead-letter -- to the EVENTS exchange, so the message is routed again
    // by its original key and lands back in the work queue.
    messageTtl: retryDelayMs,
    deadLetterExchange: names.eventsExchange,
  });
  // The dead queue has no DLX and no consumer on purpose: messages here are a
  // human's problem (inspect, fix, republish), not a loop to be retried.
  await ch.assertQueue(names.deadQueue, { durable: true });

  await ch.bindQueue(names.inboundQueue, names.eventsExchange, ISSUE_ROUTING_PATTERN);
  await ch.bindQueue(names.retryQueue, names.retryExchange, "");

  return names;
}

/** Test/cleanup helper: removes everything declareTopology created. */
export async function deleteTopology(ch: Channel, prefix: string): Promise<void> {
  const names = topologyNames(prefix);
  for (const queue of [names.inboundQueue, names.retryQueue, names.deadQueue]) await ch.deleteQueue(queue);
  for (const exchange of [names.eventsExchange, names.retryExchange]) await ch.deleteExchange(exchange);
}
