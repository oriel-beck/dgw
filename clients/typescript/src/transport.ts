import type { BrokerLogin } from './protocol.ts';

/** One event from a queue, whichever way it came. */
export interface Delivery {
  name: string;
  messageId: string;
  routingKey: string;
  redelivered: boolean;
  shard?: string;
  position?: string;
  receivedAt?: number;
  /** Discord's `d`. */
  data(): unknown;
  /** The event is handled. Does nothing once the connection is gone: it is delivered again. */
  ack(): void;
}

export interface Subscription {
  /** Stops consuming; unacknowledged events go back to the head of the queue. */
  close(): Promise<void>;
}

/** Where queues are consumed. */
export interface EventSource {
  consume(
    queue: string,
    prefetch: number,
    deliver: (d: Delivery) => void,
    onError: (err: Error) => void,
  ): Promise<Subscription>;
  close(): Promise<void>;
}

/** The connection to dgw: control requests, and events unless the bot has a RabbitMQ login of its own. */
export interface Transport extends EventSource {
  /** Sends a control request; the answer comes to Hooks.reply. Throws when disconnected. */
  request(id: string, body: object, timeoutMs: number): void;
  /** Connects with a bot's own login. */
  login(login: BrokerLogin, onClose: () => void): Promise<EventSource>;
}

export interface Hooks {
  /** A reply, or a message that follows one (type GUILD_MEMBERS_CHUNK). */
  reply(id: string, type: string | undefined, data: () => unknown): void;
  /** Nobody took the request. */
  undelivered(id: string): void;
  error(err: Error): void;
  /** The connection was lost (not after close()). */
  close(): void;
}
