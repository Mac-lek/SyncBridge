import { randomUUID } from "node:crypto";
import type { ConfirmChannel, Message } from "amqplib";
import type { IssueEvent } from "../sync/inbound/apply-issue-event";
import { topologyNames } from "./topology";

/** The broker accepted the message but no queue was bound to receive it. */
export class UnroutableMessageError extends Error {
  constructor(routingKey: string, messageId: string) {
    super(`message ${messageId} with routing key "${routingKey}" matched no queue`);
    this.name = "UnroutableMessageError";
  }
}

const PUBLISH_ID_HEADER = "x-publish-id";

/**
 * Publishes to the events exchange and resolves only once the broker has
 * taken responsibility for the message.
 *
 * - Publisher confirms: the broker acks each publish.
 * - `mandatory`: an unroutable message is sent back ('return') instead of
 *   being dropped. The return arrives BEFORE the confirm, so by the time the
 *   confirm callback runs we know whether it happened.
 */
export class EventPublisher {
  private readonly exchange: string;
  private readonly returned = new Set<string>();

  constructor(
    private readonly ch: ConfirmChannel,
    prefix: string,
  ) {
    this.exchange = topologyNames(prefix).eventsExchange;
    ch.on("return", (msg: Message) => {
      this.returned.add(String(msg.properties.headers?.[PUBLISH_ID_HEADER]));
    });
  }

  publish(routingKey: string, messageId: string, content: Buffer): Promise<void> {
    // Per publish, not per message: the same messageId may be in flight twice.
    const publishId = randomUUID();
    return new Promise((resolve, reject) => {
      this.ch.publish(
        this.exchange,
        routingKey,
        content,
        { persistent: true, mandatory: true, messageId, headers: { [PUBLISH_ID_HEADER]: publishId } },
        (err) => {
          const unroutable = this.returned.delete(publishId);
          if (err) reject(err);
          else if (unroutable) reject(new UnroutableMessageError(routingKey, messageId));
          else resolve();
        },
      );
    });
  }

  publishIssueEvent(event: IssueEvent): Promise<void> {
    return this.publish("issue.updated", event.idempotencyKey, Buffer.from(JSON.stringify(event)));
  }
}
